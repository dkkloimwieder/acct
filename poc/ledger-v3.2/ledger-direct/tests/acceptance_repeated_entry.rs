//! Acceptance tests for an entry that arrives more than once (design-v3.2 §3.1). A
//! sender that gets no answer sends the entry again. The second copy writes nothing
//! and returns the first trx. A copy with other content fails.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

async fn send(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    at: &str,
    lines: &Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_submit_trx($1, $2, $3, $4)")
        .bind(trx_type)
        .bind(source_id)
        .bind(at)
        .bind(lines)
        .fetch_one(pool)
        .await
}

async fn assert_conflict(pool: &PgPool, source_id: i64, at: &str, lines: &Value, with: &str) {
    let before = ledger_rows(pool).await;
    let err = send(pool, "po_receipt", source_id, at, lines).await.expect_err("other content");
    assert_eq!(sqlstate(&err), "23505", "{err}");
    let text = err.to_string();
    assert!(text.contains("EntryConflict:") && text.contains(with), "{text}");
    assert_eq!(ledger_rows(pool).await, before, "a conflict writes nothing");
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_repeat_returns_the_first_trx() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    seed_method_pools(&pool, &["wac", "fifo", "lifo", "std"]).await;

    let lines: Vec<Value> = [(4, 10), (1, 20), (2, 30), (1, 40), (3, 50)]
        .map(|(p, value)| value_line(p, "po_receipt_line", 3, value))
        .to_vec();
    let all = json!(lines);
    let first = send(&pool, "po_receipt", 1, T10, &all).await.expect("first copy");
    let before = ledger_rows(&pool).await;

    assert_eq!(send(&pool, "po_receipt", 1, T10, &all).await.unwrap(), first);
    // The same instant, written for another time zone.
    let elsewhere = "2026-07-11T12:00:00+02:00";
    assert_eq!(send(&pool, "po_receipt", 1, elsewhere, &all).await.unwrap(), first);
    // The order of the pools has no effect on the ledger.
    let by_pool = json!([lines[1], lines[3], lines[2], lines[4], lines[0]]);
    assert_eq!(send(&pool, "po_receipt", 1, T10, &by_pool).await.unwrap(), first);
    assert_eq!(ledger_rows(&pool).await, before, "a repeat writes nothing");

    // The same number on another type of document is another entry.
    let other = send(&pool, "inv_adjustment", 1, T10, &json!([line(1, "inv_adjustment_line", -1, 0)]))
        .await
        .unwrap();
    assert_ne!(other, first);
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_copy_with_other_content_fails() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    seed_method_pools(&pool, &["wac", "fifo"]).await;
    let (a, b) = (line(1, "po_receipt_line", 5, 100), line(1, "po_receipt_line", 2, 70));
    send(&pool, "po_receipt", 1, T10, &json!([a, b])).await.expect("first copy");

    assert_conflict(&pool, 1, T11, &json!([a, b]), "with another date").await;
    for other in [
        json!([a]),
        json!([a, b, b]),
        json!([b, a]), // the order within one pool
        json!([a, line(2, "po_receipt_line", 2, 70)]),
        json!([a, line(1, "po_receipt_line", 3, 70)]),
        json!([a, value_line(1, "po_receipt_line", 2, 141)]),
        json!([a, line(1, "inv_adjustment_line", 2, 70)]),
        json!([a, {"pool_id": 1, "line_type": "po_receipt_line", "source_id": 2,
                   "qty": 2, "value": 140}]),
        json!([]),
    ] {
        assert_conflict(&pool, 1, T10, &other, "with other lines").await;
    }
}

/// The first copy changes the ledger, so the second one can fail a check that the
/// first one passed. It returns the first trx all the same.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_repeat_does_not_repeat_the_checks() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    for id in 1..=2 {
        seed_pool(&pool, id, 1, id, "wac", "running_avg").await;
    }
    seed_pool(&pool, 3, 3, 3, "specific", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;

    receipt_at(&pool, 1, 1, T09, 5, 100).await;
    let shipment = ship_at(&pool, 1, 2, T10, 5).await.unwrap();
    let sends = [
        // All the units of the shipment arrive, so none is left for a second receipt.
        ("transfer_receipt", 3, T11, json!([arrival_line(2, shipment, 5)])),
        // The unit is in stock, and after that it is gone.
        ("po_receipt", 4, T10, json!([line(3, "po_receipt_line", 1, 777)])),
        ("inv_adjustment", 5, T11, json!([line(3, "inv_adjustment_line", -1, 0)])),
    ];
    let mut first = Vec::new();
    for (trx_type, id, at, lines) in &sends {
        first.push(send(&pool, trx_type, *id, at, lines).await.expect("first copy"));
    }
    let before = ledger_rows(&pool).await;
    for (i, (trx_type, id, at, lines)) in sends.iter().enumerate() {
        assert_eq!(send(&pool, trx_type, *id, at, lines).await.unwrap(), first[i], "{trx_type}");
    }

    // The answer is also there while the period is pending close, and after the close.
    for pool_id in [1, 2] {
        mark_dirty(&pool, pool_id).await;
    }
    drain_recalc(&pool).await;
    assert_eq!(ledger_rows(&pool).await, before, "nothing to correct");
    for state in ["closing", "closed"] {
        close_step(&pool, 1, "closer", true).await;
        assert_eq!(period_state(&pool, 1).await.0, state);
        for (i, (trx_type, id, at, lines)) in sends.iter().enumerate() {
            assert_eq!(send(&pool, trx_type, *id, at, lines).await.unwrap(), first[i], "{state}");
        }
        let err = send(&pool, "po_receipt", 9, T11, &json!([line(1, "po_receipt_line", 1, 1)]))
            .await
            .expect_err("a new entry");
        assert_eq!(sqlstate(&err), "55000", "{err}");
    }
    assert_eq!(ledger_rows(&pool).await, before, "a repeat writes nothing");
}

/// The second copy arrives while the first one is not saved yet. It waits. If the
/// first one is saved, both get the same trx. If not, the second one posts.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn two_copies_at_the_same_time_post_once() {
    let pool = connect_pool().await;
    for first_is_saved in [true, false] {
        reset_state(&pool).await;
        let f = seed_fixture(&pool, "wac", "running_avg").await;
        let lines = json!([line(f.pool_id, "po_receipt_line", 5, 100)]);

        let mut tx = pool.begin().await.unwrap();
        let first: i64 = sqlx::query_scalar("SELECT ledger_submit_trx('po_receipt', 1, $1, $2)")
            .bind(T10)
            .bind(&lines)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let second = tokio::spawn({
            let (pool, lines) = (connect_pool().await, lines.clone());
            async move { send(&pool, "po_receipt", 1, T10, &lines).await }
        });
        wait_until_blocked(&pool, "ledger_submit_trx").await;
        if first_is_saved {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let second = second.await.unwrap().expect("second copy");
        assert_eq!(second == first, first_is_saved);
        assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 1);
        assert_eq!(aggregate(&pool, f.pool_id).await, Some((5, 100, 500)));
    }
}

/// A second copy in the queue is done, and the period closes. A copy with other
/// content stops the close until a person dismisses it.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_repeat_in_the_queue_does_not_stop_the_close() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "std", "running_avg").await;
    set_standard_cost(&pool, &f, 100).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;

    let lines = json!([line(f.pool_id, "po_receipt_line", 1, 100)]);
    let direct = send(&pool, "po_receipt", 1, TS, &lines).await.unwrap();
    for source_id in [1, 2, 2] {
        enqueue(&pool, "po_receipt", source_id, lines.clone()).await;
    }
    let conflict =
        enqueue(&pool, "po_receipt", 2, json!([line(f.pool_id, "po_receipt_line", 9, 100)])).await;

    close_step(&pool, 1, "closer", false).await;
    let report = close_step(&pool, 1, "closer", false).await;
    assert_eq!(report["state"], json!("open"), "{report}");
    let (not_posted, entries) = (&report["not_posted"]["count"], &report["not_posted"]["entries"]);
    assert_eq!((not_posted, &entries[0]["id"]), (&json!(1), &json!(conflict)), "{report}");
    let error = entries[0]["error"].as_str().unwrap();
    assert!(error.contains("EntryConflict: po_receipt 2 is already in the ledger"), "{error}");

    sqlx::query("SELECT ledger_inbox_dismiss($1, 'ana', 'wrong copy')")
        .bind(conflict)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(close_period(&pool, 1, "closer", false).await["closed"], json!(true));
    let trxs: Vec<(i64, i64)> = sqlx::query_as("SELECT id, source_id FROM trx ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(trxs.iter().map(|t| t.1).collect::<Vec<_>>(), [1, 2], "each entry posts once");
    assert_eq!(trxs[0].0, direct);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM ledger_inbox WHERE status = 'done'").await,
        3,
        "the copies are done"
    );
}
