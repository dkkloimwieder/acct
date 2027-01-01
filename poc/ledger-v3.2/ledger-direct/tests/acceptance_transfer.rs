//! Transfers between locations (design-v3.2 §5.1d): a receipt takes the cost of
//! its shipment, and a new cost of the shipment moves on to the receipt.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

/// One item at `n` locations. Pool ids equal location ids.
async fn seed(pool: &PgPool, method: &str, n: i64) {
    reset_state(pool).await;
    for id in 1..=n {
        seed_pool(pool, id, 1, id, method, "running_avg").await;
    }
}

/// What the goods in transit are worth in the journal. The fixtures book issues
/// and adjustments to the same account, so count transfer lines only.
async fn in_transit(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(sum(CASE WHEN g.debit_account = $1 THEN g.amount \
                                  WHEN g.credit_account = $1 THEN -g.amount END), 0)::bigint \
           FROM posting_line g JOIN trx_line l ON l.id = g.trx_line_id \
           LEFT JOIN trx_line s ON s.id = l.source_trx_line_id \
                AND l.line_type = 'cost_adjustment_line' \
          WHERE COALESCE(s.line_type, l.line_type) IN \
                ('transfer_shipment_line', 'transfer_receipt_line')",
    )
    .bind(ADJ_ACCT)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn recorded(pool: &PgPool, line: i64) -> i64 {
    sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE id = $1")
        .bind(line)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn close_error(pool: &PgPool, period: i64) -> String {
    let report = close_period(pool, period, "test", true).await;
    assert_eq!((&report["closed"], &report["state"]), (&json!(false), &json!("open")), "{report}");
    report["error"].as_str().unwrap_or_else(|| panic!("no error: {report}")).to_string()
}

fn text<T: std::fmt::Debug>(res: Result<T, sqlx::Error>, code: &str) -> String {
    let e = res.expect_err("must be refused");
    assert_eq!(sqlstate(&e), code, "{e}");
    e.to_string()
}

/// 3 units for 1,000 arrive one by one. No value stays behind, also after a
/// correction.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn partial_receipts_add_up_to_the_shipment() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 2).await;
    receipt_at(&pool, 1, 1, T10, 1, 334).await;
    receipt_at(&pool, 1, 2, T10, 2, 333).await;
    let s = ship_at(&pool, 1, 3, T11, 3).await.unwrap();
    for i in 0..3 {
        arrive_at(&pool, 2, 4 + i, T12, s, 1).await.unwrap();
    }
    assert_eq!(aggregate(&pool, 1).await, Some((0, 333, 0)));
    assert_eq!(aggregate(&pool, 2).await, Some((3, 333, 1000)));
    assert_eq!(in_transit(&pool).await, 0);

    // 1@334 + 2@333 + 1@1001 = 2001 for 4. The shipment takes 1500.75.
    receipt_at(&pool, 1, 9, T09, 1, 1001).await;
    for p in [1, 2] {
        mark_dirty(&pool, p).await;
    }
    drain_recalc(&pool).await;
    for p in [1, 2] {
        assert_average_settled(&pool, p, "corrected").await;
    }
    assert_eq!(aggregate(&pool, 2).await.unwrap().2, 1501);
    assert_eq!(in_transit(&pool).await, 0);
    assert_eq!(misdated_corrections(&pool).await, 0);
}

/// Pool 3 ships to 2, and 2 ships to 1. The close visits the pools in ascending
/// order, so each round brings the new cost one location further.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_late_receipt_moves_through_a_chain() {
    let pool = connect_pool().await;
    for forced_close in [false, true] {
        seed(&pool, "wac", 3).await;
        let consumer = reset_feed(&pool).await;
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
        receipt_at(&pool, 3, 1, T10, 10, 100).await;
        let a = ship_at(&pool, 3, 2, T11, 8).await.unwrap();
        arrive_at(&pool, 2, 3, T11, a, 8).await.unwrap();
        let b = ship_at(&pool, 2, 4, T12, 4).await.unwrap();
        arrive_at(&pool, 1, 5, T12, b, 4).await.unwrap();
        let sale = deplete_at(&pool, 1, 6, T13, 1).await;
        ingest_all(&consumer).await;
        drain_recalc(&pool).await;
        assert_eq!(authoritative_of(&pool, sale).await, Some(100));

        receipt_at(&pool, 3, 7, T09, 10, 200).await;
        if forced_close {
            let report = loop {
                ingest_until_current(&pool, &consumer).await;
                let report = close_period(&pool, 1, "test", true).await;
                if report["gate"]["feed"]["current"] == json!(true) {
                    break report;
                }
            };
            assert_eq!(report["closed"], json!(true), "{report}");
        } else {
            ingest_all(&consumer).await;
            drain_recalc(&pool).await;
        }
        for p in 1..=3 {
            assert_average_settled(&pool, p, "chain").await;
        }
        assert_eq!(authoritative_of(&pool, sale).await, Some(150));
        assert_eq!(in_transit(&pool).await, 0);
    }
    drop_feed_slot(&pool).await;
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_receipt_must_match_its_shipment() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 2).await;
    seed_pool(&pool, 3, 2, 1, "wac", "running_avg").await;
    seed_pool(&pool, 4, 1, 4, "fifo", "running_avg").await;
    let purchase = receipt_at(&pool, 1, 1, T10, 10, 100).await;
    let s = ship_at(&pool, 1, 2, T11, 5).await.unwrap();

    for (to, at, from, qty, why) in [
        (2, T12, 999, 1, "does not exist, or is not a transfer shipment"),
        (2, T12, purchase, 1, "does not exist, or is not a transfer shipment"),
        (2, T10, s, 1, "is dated after its receipt"),
        (3, T12, s, 1, "is not another location of the same item"),
        (4, T12, s, 1, "is not another location of the same item"),
        (1, T12, s, 1, "is not another location of the same item"),
        (2, T12, s, 6, "has 5 units in transit, and 6 arrive"),
        (2, T12, s, -1, "a positive qty"),
    ] {
        let message = text(arrive_at(&pool, to, 3, at, from, qty).await, "22023");
        assert!(message.contains(why), "{message}");
    }
    for bad in [
        line(2, "transfer_receipt_line", 1, 100),
        json!({"pool_id": 2, "line_type": "transfer_receipt_line", "source_id": 1, "qty": 1,
               "value": 100, "shipment_line_id": s}),
        json!({"pool_id": 2, "line_type": "po_receipt_line", "source_id": 1, "qty": 1,
               "value": 0, "shipment_line_id": s}),
    ] {
        let message = text(submit_line(&pool, "transfer_receipt", 3, T12, bad).await, "22023");
        assert!(message.contains("needs"), "{message}");
    }

    // Two lines of one document count together.
    let two = json!([arrival_line(2, s, 3), arrival_line(2, s, 3)]);
    let message = text(submit(&pool, "transfer_receipt", 3, two).await, "22023");
    assert!(message.contains("6 arrive"), "{message}");
    submit(&pool, "transfer_receipt", 3, json!([arrival_line(2, s, 3), arrival_line(2, s, 2)]))
        .await
        .unwrap();
    assert!(text(arrive_at(&pool, 2, 4, T12, s, 1).await, "22023").contains("has 0 units"));
}

/// Two receipts of one shipment at the same time cannot take more than it has.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn concurrent_receipts_share_one_shipment() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 3).await;
    receipt_at(&pool, 1, 1, T10, 7, 100).await;
    receipt_at(&pool, 1, 2, T10, 4, 103).await;
    let s = ship_at(&pool, 1, 3, T11, 11).await.unwrap();
    let tries = (0..8).map(|i| {
        let pool = pool.clone();
        tokio::spawn(async move { arrive_at(&pool, 2 + i % 2, 10 + i, T12, s, 2).await })
    });
    let mut arrived = 0;
    for t in tries.collect::<Vec<_>>() {
        match t.await.unwrap() {
            Ok(_) => arrived += 1,
            Err(e) => assert!(e.to_string().contains("has 1 units in transit"), "{e}"),
        }
    }
    assert_eq!(arrived, 5);
    arrive_at(&pool, 2, 20, T12, s, 1).await.unwrap();
    assert_eq!(in_transit(&pool).await, 0);
}

/// 1 ships to 2, and 2 ships a part back in the same period average.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_circle_stops_the_engine_until_the_range_changes() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 3).await;
    set_feed_required(&pool, false).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    set_average_range(&pool, 1, "-infinity", "period").await.unwrap();
    receipt_at(&pool, 1, 1, "2026-07-02T09:00:00+00:00", 10, 100).await;
    let out = ship_at(&pool, 1, 2, "2026-07-03T09:00:00+00:00", 6).await.unwrap();
    let there = arrive_at(&pool, 2, 3, "2026-07-03T10:00:00+00:00", out, 6).await.unwrap();
    let back = ship_at(&pool, 2, 4, "2026-07-04T09:00:00+00:00", 2).await.unwrap();
    let again = arrive_at(&pool, 1, 5, "2026-07-04T10:00:00+00:00", back, 2).await.unwrap();
    // Pool 3 is not in the circle and does not depend on it.
    receipt_at(&pool, 3, 6, T10, 5, 70).await;
    deplete_at(&pool, 3, 7, T11, 1).await;

    for p in 1..=3 {
        mark_dirty(&pool, p).await;
    }
    let reports = drain_recalc(&pool).await;
    for r in &reports {
        let expected = match r["pool_id"].as_i64().unwrap() {
            3 => Value::Null,
            _ => json!({"pools": [1, 2], "lines": [there, again]}),
        };
        let circle = match &r["circle"] {
            Value::Null => Value::Null,
            c => json!({"pools": c["pools"], "lines": c["transfer_receipt_lines"]}),
        };
        assert_eq!(circle, expected, "{r}");
    }
    assert_average_settled(&pool, 3, "outside the circle").await;
    let stopped: Vec<i64> =
        sqlx::query_scalar("SELECT pool_id FROM transfer_circles ORDER BY 1").fetch_all(&pool).await.unwrap();
    assert_eq!(stopped, vec![1, 2]);
    assert_eq!(count(&pool, "SELECT count(*) FROM cost_settlement WHERE depletion_trx_line_id IN \
                             (SELECT id FROM trx_line WHERE pool_id < 3)").await, 0);
    let report = settle_pool(&pool, 1).await;
    assert_eq!(report["settled"], json!(false), "{report}");

    // The close names the pools, and force does not help.
    let report = close_period(&pool, 1, "test", false).await;
    assert_eq!(report["closed"], json!(false));
    assert_eq!(report["state"], json!("open"), "a person must end the circle");
    assert_eq!(report["gate"]["circles"].as_array().unwrap().len(), 2, "{report}");
    let e = close_error(&pool, 1).await;
    assert!(e.contains("TransferCircle"), "{e}");

    // Days 3 and 4 share a range of two days, so the circle stays. A range of one
    // day separates them.
    set_average_range(&pool, 1, PERIOD_START, "2").await.unwrap();
    drain_recalc(&pool).await;
    assert_eq!(count(&pool, "SELECT count(*) FROM transfer_circles").await, 2);
    set_average_range(&pool, 1, PERIOD_START, "1").await.unwrap();
    drain_recalc(&pool).await;
    for p in 1..=3 {
        assert_average_settled(&pool, p, "one day").await;
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM transfer_circles").await, 0);
    assert_eq!(in_transit(&pool).await, 0);
    let report = close_period(&pool, 1, "test", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
}

/// Pool 1 ships before it has stock. The purchase that was missing ends the
/// circle for both pools, although it touches only pool 1.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_missing_receipt_ends_a_shortage_circle() {
    let pool = connect_pool().await;
    for method in ["fifo", "lifo"] {
        seed(&pool, method, 2).await;
        let out = ship_at(&pool, 1, 2, T10, 6).await.unwrap();
        arrive_at(&pool, 2, 3, T10, out, 6).await.unwrap();
        let back = ship_at(&pool, 2, 4, T11, 6).await.unwrap();
        arrive_at(&pool, 1, 5, T12, back, 6).await.unwrap();
        mark_dirty(&pool, 1).await;
        mark_dirty(&pool, 2).await;
        drain_recalc(&pool).await;
        assert_eq!(count(&pool, "SELECT count(*) FROM transfer_circles").await, 2, "{method}");

        receipt_at(&pool, 1, 6, T09, 6, 55).await;
        mark_dirty(&pool, 1).await;
        drain_recalc(&pool).await;
        assert_eq!(count(&pool, "SELECT count(*) FROM transfer_circles").await, 0, "{method}");
        for line in [out, back] {
            assert_eq!(authoritative_of(&pool, line).await, Some(55), "{method}");
        }
        assert_eq!(layer_value(&pool, 1).await, 330);
        assert_eq!(layer_value(&pool, 2).await, 0);
    }
}

/// FIFO: the receipt opens a layer at the cost of the shipment.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn fifo_layers_follow_the_shipment() {
    let pool = connect_pool().await;
    seed(&pool, "fifo", 2).await;
    receipt_at(&pool, 1, 1, T10, 10, 100).await;
    let s = ship_at(&pool, 1, 2, T11, 4).await.unwrap();
    let r = arrive_at(&pool, 2, 3, T12, s, 4).await.unwrap();
    let sale = deplete_at(&pool, 2, 4, T13, 1).await;
    assert_eq!(recorded(&pool, r).await, 100);
    for p in [1, 2] {
        mark_dirty(&pool, p).await;
    }
    drain_recalc(&pool).await;

    // An older layer for the shipment: 4@70.
    receipt_at(&pool, 1, 5, T09, 10, 70).await;
    mark_dirty(&pool, 1).await;
    sqlx::query(
        "UPDATE pool_settlement SET recost_floor_posted_at = '-infinity', recost_floor_id = 0 \
          WHERE pool_id = 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    drain_recalc(&pool).await;
    assert_eq!(authoritative_of(&pool, s).await, Some(70));
    assert_eq!(authoritative_of(&pool, r).await, Some(70));
    assert_eq!(authoritative_of(&pool, sale).await, Some(70));
    assert_eq!(layer_value(&pool, 2).await, 210);
    assert_eq!(in_transit(&pool).await, 0);
    let streams = item_entries(&pool, 1).await;
    assert_transfer_receipts(&pool, 2, &streams[&2], "fifo").await;
}

/// Standard: both locations keep their own standard cost, and the difference is
/// a variance. Specific: the receipt takes the cost of the one layer.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn standard_and_specific_receipts_take_the_shipment_cost() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    for (id, cost) in [(1, 100), (2, 130)] {
        let f = seed_pool(&pool, id, 1, id, "std", "running_avg").await;
        set_standard_cost(&pool, &f, cost).await;
    }
    receipt_at(&pool, 1, 1, T10, 10, 100).await;
    let s = ship_at(&pool, 1, 2, T11, 4).await.unwrap();
    arrive_at(&pool, 2, 3, T12, s, 4).await.unwrap();
    assert_eq!(aggregate(&pool, 2).await, Some((4, 130, 520)));
    assert_eq!(in_transit(&pool).await, 0);
    let variance = count(
        &pool,
        "SELECT sum(CASE WHEN credit_account = 300 THEN amount \
                         WHEN debit_account = 300 THEN -amount ELSE 0 END)::bigint FROM posting_line",
    )
    .await;
    assert_eq!(variance, 120);

    seed(&pool, "specific", 2).await;
    receipt_at(&pool, 1, 1, T10, 3, 777).await;
    let s = ship_at(&pool, 1, 2, T11, 3).await.unwrap();
    let r = arrive_at(&pool, 2, 3, T12, s, 3).await.unwrap();
    assert_eq!(recorded(&pool, r).await, 777);
    assert_eq!(in_transit(&pool).await, 0);
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_staging_path_takes_the_shipment_too() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 2).await;
    receipt_at(&pool, 1, 1, T09, 5, 100).await;
    let s = ship_at(&pool, 1, 2, T10, 5).await.unwrap();
    enqueue(&pool, "transfer_receipt", 3, json!([arrival_line(2, s, 5)])).await;
    drain(&pool, 10).await;
    assert_eq!(aggregate(&pool, 2).await, Some((5, 100, 500)));
}

/// The goods travel over a period end. The June cost is final, and the July
/// receipt has it.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_receipt_after_the_close_takes_the_final_cost() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 2).await;
    set_feed_required(&pool, false).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    set_average_range(&pool, 1, "-infinity", "period").await.unwrap();
    receipt_at(&pool, 1, 1, T10, 10, 100).await;
    let s = ship_at(&pool, 1, 2, T11, 4).await.unwrap();
    let early = arrive_at(&pool, 2, 3, N09, s, 1).await.unwrap();
    receipt_at(&pool, 1, 4, T13, 10, 200).await;
    let report = close_period(&pool, 1, "test", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
    let late = arrive_at(&pool, 2, 5, N10, s, 3).await.unwrap();
    assert_eq!((recorded(&pool, early).await, recorded(&pool, late).await), (100, 150));
    mark_dirty(&pool, 2).await;
    drain_recalc(&pool).await;
    assert_average_settled(&pool, 2, "after the close").await;
    assert_eq!(aggregate(&pool, 2).await, Some((4, 150, 600)));
    assert_eq!(in_transit(&pool).await, 0);
}

/// Two locations of one item never recalculate at the same time.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_worker_skips_an_item_that_is_in_work() {
    let pool = connect_pool().await;
    seed(&pool, "wac", 2).await;
    seed_pool(&pool, 3, 2, 1, "wac", "running_avg").await;
    for p in 1..=3 {
        receipt_at(&pool, p, p, T10, 1, 100).await;
        mark_dirty(&pool, p).await;
    }
    let step = "SELECT ledger_recalc_step()";
    let mut first = pool.begin().await.unwrap();
    let r: Value = sqlx::query_scalar(step).fetch_one(&mut *first).await.unwrap();
    assert_eq!(r["pool_id"], json!(1));
    let mut second = pool.begin().await.unwrap();
    let r: Value = sqlx::query_scalar(step).fetch_one(&mut *second).await.unwrap();
    assert_eq!(r["pool_id"], json!(3), "pool 2 is the same item as pool 1");
    assert_eq!(recalc_step(&pool).await["claimed"], json!(false));
    first.commit().await.unwrap();
    assert_eq!(recalc_step(&pool).await["pool_id"], json!(2));
    second.commit().await.unwrap();
}
