//! Acceptance tests for `ledger_staging_drain` (SPIKE-A shape, design-v3.2
//! §3): claim semantics (SKIP LOCKED, id order, limit), per-submission failure
//! isolation via subtransactions, outcome marking, no-double-apply under
//! concurrent committers, and entries that reach the ledger before the receipt of
//! their goods.

mod common;

use common::*;
use serde_json::json;
use sqlx::PgPool;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn staging_drain() {
    let pool = connect_pool().await;

    // ── empty queue returns 0 ───────────────────────────────────────────
    reset_state(&pool).await;
    assert_eq!(drain(&pool, 10).await, 0, "empty queue");

    // ── happy path: enqueue → drain → done + ledger state matches direct ─
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    enqueue(&pool, "po_receipt", 1, json!([line(f.pool_id, "po_receipt_line", 10, 100)])).await;
    enqueue(&pool, "inv_adjustment", 2, json!([line(f.pool_id, "inv_adjustment_line", -4, 0)]))
        .await;

    assert_eq!(drain(&pool, 10).await, 2, "claims both rows");
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'done'").await,
        2,
        "both marked done"
    );
    // Same math as the direct path: 10@100 then deplete 4 at avg 100.
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((6, 100, 600)), "drained state");
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 2);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE drained_at IS NULL").await,
        0,
        "drained_at stamped"
    );

    // ── failure isolation: a bad submission fails alone ─────────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    enqueue(&pool, "po_receipt", 10, json!([line(f.pool_id, "po_receipt_line", 5, 100)])).await;
    // An unknown pool must fail alone.
    let bad_id =
        enqueue(&pool, "inv_adjustment", 11, json!([line(999, "inv_adjustment_line", -50, 0)])).await;
    enqueue(&pool, "inv_adjustment", 12, json!([line(f.pool_id, "inv_adjustment_line", -2, 0)]))
        .await;

    assert_eq!(drain(&pool, 10).await, 3, "claims all three");
    let (status, error): (String, Option<String>) =
        sqlx::query_as("SELECT status, error FROM ledger_inbox WHERE id = $1")
            .bind(bad_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "failed", "bad row failed");
    assert!(
        error.as_deref().unwrap_or_default().contains("pool_id=999"),
        "error text recorded: {error:?}"
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'done'").await,
        2,
        "neighbors unaffected"
    );
    // Receipt 5@100 applied, the bad row rolled back, deplete 2 applied.
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((3, 100, 300)), "isolated failure");
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 2, "failed trx rolled back");

    // Duplicate (trx_type, source_id) inside the queue: second marks failed.
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    enqueue(&pool, "po_receipt", 20, json!([line(f.pool_id, "po_receipt_line", 1, 10)])).await;
    enqueue(&pool, "po_receipt", 20, json!([line(f.pool_id, "po_receipt_line", 1, 10)])).await;
    assert_eq!(drain(&pool, 10).await, 2);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'failed'").await,
        1,
        "duplicate idempotency-key row failed"
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 1, "applied exactly once");

    // ── limit respected; drain continues where it left off ──────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    for i in 0..5 {
        enqueue(&pool, "po_receipt", 30 + i, json!([line(f.pool_id, "po_receipt_line", 1, 10)]))
            .await;
    }
    assert_eq!(drain(&pool, 2).await, 2, "limit 2");
    assert_eq!(drain(&pool, 2).await, 2, "limit 2 again");
    assert_eq!(drain(&pool, 2).await, 1, "tail");
    assert_eq!(drain(&pool, 2).await, 0, "drained dry");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((5, 10, 50)));

    // ── concurrent committers: SKIP LOCKED, no double-apply ────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    for i in 0..50 {
        enqueue(&pool, "po_receipt", 100 + i, json!([line(f.pool_id, "po_receipt_line", 1, 10)]))
            .await;
    }
    let mut handles = Vec::new();
    for _ in 0..4 {
        let committer = connect_pool().await;
        handles.push(tokio::spawn(async move {
            let mut claimed = 0i64;
            loop {
                let n = drain(&committer, 7).await;
                if n == 0 {
                    break;
                }
                claimed += n;
            }
            claimed
        }));
    }
    let mut total_claimed = 0;
    for h in handles {
        total_claimed += h.await.expect("committer task");
    }
    assert_eq!(total_claimed, 50, "every row claimed exactly once");
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 50, "no double-apply");
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'done'").await,
        50
    );
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((50, 10, 500)), "commutative total");

    println!("acceptance_staging_drain: all assertions passed");
}

/// A transient error says nothing about the envelope, so the drain must raise
/// it and leave the batch pending instead of failing the rows for good.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn transient_errors_leave_envelopes_pending() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    submit(&pool, "po_receipt", 1, json!([line(f.pool_id, "po_receipt_line", 10, 100)]))
        .await
        .expect("seed receipt");
    enqueue(&pool, "inv_adjustment", 2, json!([line(f.pool_id, "inv_adjustment_line", -4, 0)]))
        .await;

    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pool_state WHERE pool_id = $1 FOR UPDATE")
        .bind(f.pool_id)
        .execute(&mut *holder)
        .await
        .unwrap();

    let mut drainer = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout = '100ms'").execute(&mut *drainer).await.unwrap();
    let err = sqlx::query("SELECT ledger_staging_drain(10)")
        .execute(&mut *drainer)
        .await
        .expect_err("the lock timeout must surface");
    assert_eq!(sqlstate(&err), "55P03", "{err}");
    drainer.rollback().await.unwrap();

    // A caller can catch the error and carry on: its handler's write commits.
    sqlx::raw_sql(
        "DO $$ BEGIN \
           PERFORM set_config('lock_timeout', '100ms', true); \
           BEGIN \
             PERFORM ledger_staging_drain(10); \
           EXCEPTION WHEN lock_not_available THEN \
             INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines, status) \
             VALUES ('po_receipt', 99, now(), '[]'::jsonb, 'done'); \
           END; \
         END $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE source_id = 99").await,
        1,
        "the handler's write is committed"
    );
    holder.rollback().await.unwrap();

    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'pending'").await,
        1,
        "the envelope is still claimable"
    );
    assert_eq!(drain(&pool, 10).await, 1);
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((6, 100, 600)));
}

/// One non-finite business time would fail the claim query for every batch.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn infinite_posted_at_is_rejected_at_enqueue() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    for at in ["infinity", "-infinity"] {
        let err = sqlx::query(
            "INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines) \
             VALUES ('po_receipt', 1, $1::timestamptz, '[]'::jsonb)",
        )
        .bind(at)
        .execute(&pool)
        .await
        .expect_err("non-finite posted_at must be rejected");
        assert_eq!(sqlstate(&err), "22008", "{err}");
    }
}

/// One worker claims a receipt and stops before it commits. A second worker then
/// takes the entry that moves the same goods out. No method loses the entry. The
/// stock and the value are the same as in the normal order.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn goods_that_leave_before_their_receipt_are_never_lost() {
    let pool = connect_pool().await;
    for method in ["fifo", "lifo", "wac", "std", "specific"] {
        reset_state(&pool).await;
        let f = seed_fixture(&pool, method, "running_avg").await;
        set_standard_cost(&pool, &f, 70).await;
        // The first worker stops on this pool, before it gets to the receipt.
        let other = seed_pool(&pool, 9, 9, 9, "fifo", "running_avg").await;
        submit(&pool, "po_receipt", 1, json!([line(other.pool_id, "po_receipt_line", 1, 10)]))
            .await
            .expect("stock of the other pool");
        enqueue(&pool, "po_receipt", 2, json!([line(other.pool_id, "po_receipt_line", 1, 10)])).await;
        enqueue(&pool, "po_receipt", 3, json!([line(f.pool_id, "po_receipt_line", 1, 100)])).await;
        enqueue(&pool, "inv_adjustment", 4, json!([line(f.pool_id, "inv_adjustment_line", -1, 0)]))
            .await;

        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pool_state WHERE pool_id = 9 FOR UPDATE")
            .execute(&mut *holder)
            .await
            .unwrap();
        let first = tokio::spawn({
            let pool = pool.clone();
            async move { drain(&pool, 2).await }
        });
        while count(&pool, "SELECT count(*) FROM pg_locks WHERE NOT granted").await == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(drain(&pool, 10).await, 1, "{method}: the second worker takes the last entry");
        let second: (String, Option<String>) =
            sqlx::query_as("SELECT status, error FROM ledger_inbox WHERE source_id = 4")
                .fetch_one(&pool)
                .await
                .unwrap();
        if method == "specific" {
            assert_eq!(second.0, "pending");
            assert!(second.1.unwrap().contains("holds no unit"));
            assert_eq!(drain(&pool, 10).await, 0, "a worker that loops does not claim it at once");
        } else {
            assert_eq!(second, ("done".into(), None), "{method}");
            assert_eq!(aggregate(&pool, f.pool_id).await.unwrap().0, -1, "{method}");
        }
        holder.rollback().await.unwrap();
        assert_eq!(first.await.unwrap(), 2, "{method}");

        if method == "specific" {
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            assert_eq!(drain(&pool, 10).await, 1, "the entry posts after the receipt");
        }
        assert_eq!(
            count(
                &pool,
                "SELECT count(*) FROM ledger_inbox \
                  WHERE status = 'done' AND error IS NULL AND retry_at IS NULL",
            )
            .await,
            3,
            "{method}: every entry is posted"
        );
        mark_dirty(&pool, f.pool_id).await;
        drain_recalc(&pool).await;
        let (qty, _, value) = aggregate(&pool, f.pool_id).await.unwrap();
        assert_eq!((qty, value), (0, 0), "{method}: the receipt and the entry cancel out");
    }
}

/// A unit that comes back before its departure is posted waits too. A wrong
/// quantity is a wrong entry, so it does not wait.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_specific_unit_waits_until_it_can_move() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "specific", "running_avg").await;
    let receipt = |cost| json!([line(f.pool_id, "po_receipt_line", 1, cost)]);
    let out = |qty: i64| json!([line(f.pool_id, "inv_adjustment_line", -qty, 0)]);
    enqueue(&pool, "po_receipt", 1, receipt(100)).await;
    enqueue(&pool, "po_receipt", 2, receipt(120)).await;
    enqueue(&pool, "inv_adjustment", 3, out(2)).await;
    enqueue(&pool, "inv_adjustment", 4, out(1)).await;
    assert_eq!(drain(&pool, 10).await, 4);
    let rows: Vec<(i64, String, bool)> = sqlx::query_as(
        "SELECT source_id, status, retry_at > now() IS TRUE FROM ledger_inbox ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, "done".into(), false),
            (2, "pending".into(), true),
            (3, "failed".into(), false),
            (4, "done".into(), false),
        ]
    );

    sqlx::query("UPDATE ledger_inbox SET retry_at = now() WHERE status = 'pending'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(drain(&pool, 10).await, 1);
    assert_eq!(aggregate(&pool, f.pool_id).await.map(|a| (a.0, a.2)), Some((1, 120)));

    // Each attempt doubles the pause, up to one minute.
    enqueue(&pool, "po_receipt", 5, receipt(130)).await;
    for (age, pause) in [("0 seconds", 1.0), ("20 seconds", 20.0), ("3 hours", 60.0)] {
        sqlx::query(
            "UPDATE ledger_inbox SET retry_at = NULL, enqueued_at = clock_timestamp() - $1::interval \
              WHERE source_id = 5",
        )
        .bind(age)
        .execute(&pool)
        .await
        .unwrap();
        let before: f64 = epoch(&pool, "clock_timestamp()").await;
        assert_eq!(drain(&pool, 10).await, 1);
        let wait = epoch(&pool, "(SELECT retry_at FROM ledger_inbox WHERE source_id = 5)").await - before;
        assert!((pause..pause + 5.0).contains(&wait), "{age}: {wait}");
    }
}

async fn epoch(pool: &PgPool, at: &str) -> f64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT extract(epoch FROM {at})::float8")))
        .fetch_one(pool)
        .await
        .unwrap()
}
