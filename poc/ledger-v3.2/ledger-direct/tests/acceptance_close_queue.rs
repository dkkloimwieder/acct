//! Acceptance tests for a period close with entries in `ledger_inbox` (design-v3.2
//! §7.1): the pending close takes no new entry, waits for the entries that are
//! being saved, and posts every queued entry of the period. An entry that the
//! ledger cannot post stops the close until a person retries or dismisses it.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

async fn setup(method: &str) -> (PgPool, Fixture) {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, method, "running_avg").await;
    set_standard_cost(&pool, &f, 100).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    (pool, f)
}

const ENQUEUE: &str = "INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines) \
                       VALUES ($1::trx_type, $2, $3::timestamptz, $4) RETURNING id";

async fn queue_at(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    at: &str,
    line: Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(ENQUEUE)
        .bind(trx_type)
        .bind(source_id)
        .bind(at)
        .bind(json!([line]))
        .fetch_one(pool)
        .await
}

fn receipt(f: &Fixture) -> Value {
    line(f.pool_id, "po_receipt_line", 1, 100)
}

fn out(f: &Fixture) -> Value {
    line(f.pool_id, "inv_adjustment_line", -1, 0)
}

async fn statuses(pool: &PgPool) -> Vec<(i64, String)> {
    sqlx::query_as("SELECT source_id, status FROM ledger_inbox ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// Wait until a statement that contains `text` waits for a lock.
async fn wait_until_blocked(pool: &PgPool, text: &str) {
    for _ in 0..400 {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
              WHERE datname = current_database() AND wait_event_type = 'Lock' \
                AND pid <> pg_backend_pid() AND position($1 IN query) > 0)",
        )
        .bind(text)
        .fetch_one(pool)
        .await
        .unwrap();
        if blocked {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{text} never waited for a lock");
}

/// From the first call on, no entry of the period or of an earlier date comes in, on
/// any path. The next period takes entries. A stopped close takes them all again.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_pending_close_takes_no_entry() {
    let (pool, f) = setup("std").await;
    let report = close_step(&pool, 1, "closer", true).await;
    assert_eq!(
        report,
        json!({"period_id": 1, "closed": false, "state": "closing", "step": "pending"})
    );

    let before = "2026-06-15T09:00:00+00:00";
    for (id, at) in [(1, T09), (2, before)] {
        let queued = queue_at(&pool, "po_receipt", id, at, receipt(&f)).await.unwrap_err();
        let direct = submit_raw_at(&pool, id, at, receipt(&f)).await.unwrap_err();
        let cost = change_standard_cost(&pool, f.sku_id, f.loc_id, 120, at).await.unwrap_err();
        for err in [queued, direct, cost] {
            assert_eq!(sqlstate(&err), "55000", "{err}");
            assert!(err.to_string().contains("PeriodClosing:"), "{err}");
        }
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 0, "nothing was written");
    queue_at(&pool, "po_receipt", 3, N09, receipt(&f)).await.expect("queue, next period");
    submit_raw_at(&pool, 4, N09, receipt(&f)).await.expect("direct, next period");
    // An entry of the next period cannot move into this one.
    let err = sqlx::query("UPDATE ledger_inbox SET posted_at = $1::timestamptz")
        .bind(T09)
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("PeriodClosing:"), "{err}");

    let cancel = "SELECT ledger_cancel_close(1)";
    assert!(sqlx::query_scalar::<_, bool>(cancel).fetch_one(&pool).await.unwrap());
    assert!(!sqlx::query_scalar::<_, bool>(cancel).fetch_one(&pool).await.unwrap());
    queue_at(&pool, "po_receipt", 5, T09, receipt(&f)).await.expect("queue, close stopped");
    submit_raw_at(&pool, 6, before, receipt(&f)).await.expect("direct, close stopped");

    // After the close, the sender sees the error at once.
    drain(&pool, 10).await;
    assert_eq!(close_period(&pool, 1, "closer", true).await["closed"], json!(true));
    let err = queue_at(&pool, "po_receipt", 7, T09, receipt(&f)).await.unwrap_err();
    assert!(err.to_string().contains("PeriodClosed:"), "{err}");
}

async fn submit_raw_at(
    pool: &PgPool,
    source_id: i64,
    at: &str,
    line: Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_submit_trx('po_receipt', $1, $2, $3)")
        .bind(source_id)
        .bind(at)
        .bind(json!([line]))
        .fetch_one(pool)
        .await
}

/// A caller saves an entry while the close starts. The pending close waits for it,
/// and the entry is in the closed period. An entry that starts while the close waits
/// is refused.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_pending_close_waits_for_an_entry_that_is_being_saved() {
    const DIRECT: &str =
        "SELECT ledger_submit_trx($1, $2, $3, $4) AS direct";
    for save in [ENQUEUE, DIRECT] {
        let (pool, f) = setup("fifo").await;
        let mut saving = pool.begin().await.unwrap();
        sqlx::query(save)
            .bind("po_receipt")
            .bind(1i64)
            .bind(T09)
            .bind(json!([receipt(&f)]))
            .execute(&mut *saving)
            .await
            .unwrap();

        let other = connect_pool().await;
        let closer =
            tokio::spawn(async move { close_step(&other, 1, "closer", true).await });
        wait_until_blocked(&pool, "ledger_close_period").await;
        let (other, late) = (connect_pool().await, receipt(&f));
        let late =
            tokio::spawn(async move { queue_at(&other, "po_receipt", 2, T09, late).await });
        wait_until_blocked(&pool, "INSERT INTO ledger_inbox").await;

        saving.commit().await.unwrap();
        assert_eq!(closer.await.unwrap()["step"], json!("pending"));
        let err = late.await.unwrap().unwrap_err();
        assert!(err.to_string().contains("PeriodClosing:"), "{err}");

        let mut report = close_step(&pool, 1, "closer", true).await;
        if save == ENQUEUE {
            assert_eq!(report["posted"], json!(1), "{report}");
            report = close_step(&pool, 1, "closer", true).await;
        }
        assert_eq!(report["closed"], json!(true), "{report}");
        assert_eq!(aggregate(&pool, f.pool_id).await, Some((1, 100, 100)));
    }
}

/// The close posts every entry of the period, also one that waits for a unit, and it
/// waits for the entries that a worker has in hand. It leaves the next period alone.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_close_posts_the_queue_of_its_period() {
    let (pool, f) = setup("specific").await;
    let other = seed_pool(&pool, 2, 2, 2, "wac", "running_avg").await;
    queue_at(&pool, "po_receipt", 1, T09, receipt(&other)).await.unwrap();
    // The unit leaves before its receipt in the order of the queue.
    queue_at(&pool, "inv_adjustment", 2, T10, out(&f)).await.unwrap();
    queue_at(&pool, "po_receipt", 3, T09, receipt(&f)).await.unwrap();
    queue_at(&pool, "po_receipt", 4, N09, receipt(&other)).await.unwrap();
    queue_at(&pool, "po_receipt", 5, "2026-06-15T09:00:00+00:00", receipt(&other)).await.unwrap();

    let mut worker = pool.begin().await.unwrap();
    let claimed: i64 = sqlx::query_scalar("SELECT ledger_staging_drain(1)")
        .fetch_one(&mut *worker)
        .await
        .unwrap();
    assert_eq!(claimed, 1);
    // The worker holds the fence too, so the close is already pending here.
    let closer_pool = connect_pool().await;
    let closer = tokio::spawn(async move {
        let first = close_step(&closer_pool, 1, "closer", false).await;
        (first, close_step(&closer_pool, 1, "closer", false).await)
    });
    wait_until_blocked(&pool, "ledger_close_period").await;
    worker.rollback().await.unwrap();
    let (first, second) = closer.await.unwrap();
    assert_eq!(first["step"], json!("pending"));
    assert_eq!(
        second,
        json!({"period_id": 1, "closed": false, "state": "closing", "step": "queue", "posted": 4})
    );
    assert_eq!(
        statuses(&pool).await,
        [(1, "done"), (2, "done"), (3, "done"), (4, "pending"), (5, "done")]
            .map(|(id, status)| (id, status.to_string()))
    );
    assert_eq!(close_step(&pool, 1, "closer", true).await["closed"], json!(true));
    assert_eq!(drain(&pool, 10).await, 1);
    assert_eq!(aggregate(&pool, other.pool_id).await, Some((3, 100, 300)));
}

/// A worker that claimed entries after the pending close keeps the close waiting, and
/// the close does not post them again.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_close_waits_for_a_worker() {
    let (pool, f) = setup("wac").await;
    queue_at(&pool, "po_receipt", 1, T09, receipt(&f)).await.unwrap();
    close_step(&pool, 1, "closer", true).await;
    let mut worker = pool.begin().await.unwrap();
    sqlx::query("SELECT ledger_staging_drain(1)").execute(&mut *worker).await.unwrap();

    let other = connect_pool().await;
    let closer = tokio::spawn(async move { close_step(&other, 1, "closer", true).await });
    wait_until_blocked(&pool, "ledger_close_period").await;
    worker.commit().await.unwrap();
    let report = closer.await.unwrap();
    assert_eq!(report["closed"], json!(true), "{report}");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((1, 100, 100)));
}

/// An entry that the ledger cannot post opens the period again, forced or not. A
/// person retries it after a correction, or dismisses it with a name and a reason.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_entry_that_cannot_post_stops_the_close() {
    let (pool, f) = setup("specific").await;
    let missing = line(7, "po_receipt_line", 1, 100);
    let unknown = queue_at(&pool, "po_receipt", 1, T09, missing).await.unwrap();
    let waits = queue_at(&pool, "inv_adjustment", 2, T10, out(&f)).await.unwrap();
    queue_at(&pool, "po_receipt", 3, N09, line(8, "po_receipt_line", 1, 100)).await.unwrap();
    drain(&pool, 10).await;

    for force in [false, true] {
        let report = close_period(&pool, 1, "closer", force).await;
        assert_eq!((&report["state"], &report["step"]), (&json!("open"), &json!("queue")));
        assert_eq!(report["not_posted"]["count"], json!(2), "{report}");
        let entries = report["not_posted"]["entries"].as_array().unwrap();
        for (entry, id, status, error) in [
            (&entries[0], unknown, "failed", "pool_id=7"),
            (&entries[1], waits, "pending", "holds no unit"),
        ] {
            assert_eq!((&entry["id"], &entry["status"]), (&json!(id), &json!(status)));
            assert!(entry["error"].as_str().unwrap().contains(error), "{entry}");
        }
        assert_eq!(period_state(&pool, 1).await.0, "open");
    }

    let retry = "SELECT ledger_inbox_retry($1)";
    let err = sqlx::query(retry).bind(waits).execute(&pool).await.unwrap_err();
    assert!(err.to_string().contains("is not a failed entry"), "{err}");
    // A pending close refuses the retry, because its queue takes no new entry.
    close_step(&pool, 1, "closer", true).await;
    let err = sqlx::query(retry).bind(unknown).execute(&pool).await.unwrap_err();
    assert!(err.to_string().contains("PeriodClosing:"), "{err}");
    sqlx::query("SELECT ledger_cancel_close(1)").execute(&pool).await.unwrap();

    // The missing configuration comes, and the retry posts the entry.
    let added = seed_pool(&pool, 7, 7, 7, "fifo", "running_avg").await;
    sqlx::query(retry).bind(unknown).execute(&pool).await.unwrap();

    let dismiss = async |id: i64, actor: Option<&str>, reason: Option<&str>| {
        sqlx::query("SELECT ledger_inbox_dismiss($1, $2, $3)")
            .bind(id)
            .bind(actor)
            .bind(reason)
            .execute(&pool)
            .await
    };
    for (actor, reason) in [(None, Some("why")), (Some("ops"), None), (Some("ops"), Some(" "))] {
        let err = dismiss(waits, actor, reason).await.unwrap_err();
        assert_eq!(sqlstate(&err), "23514", "{err}");
    }
    dismiss(waits, Some("ops"), Some("entered twice")).await.unwrap();
    for id in [waits, 999] {
        let err = dismiss(id, Some("ops"), Some("again")).await.unwrap_err();
        assert!(err.to_string().contains("waits or failed"), "{err}");
    }

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["posted"], json!(1), "{report}");
    let report = close_step(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true), "the next period does not count: {report}");
    assert_eq!(aggregate(&pool, added.pool_id).await, Some((1, 100, 100)));
    let kept: (String, String, String) = sqlx::query_as(
        "SELECT status, dismissed_by, dismiss_reason FROM ledger_inbox WHERE id = $1",
    )
    .bind(waits)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(kept, ("dismissed".into(), "ops".into(), "entered twice".into()));
}

/// The queue reads the periods after a lock, so an old snapshot is refused.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_queue_refuses_an_old_snapshot() {
    let (pool, f) = setup("fifo").await;
    let mut tx = pool.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ").await.unwrap();
    let err = sqlx::query(ENQUEUE)
        .bind("po_receipt")
        .bind(1i64)
        .bind(T09)
        .bind(json!([receipt(&f)]))
        .execute(&mut *tx)
        .await
        .unwrap_err();
    assert_eq!(sqlstate(&err), "0A000", "{err}");
}
