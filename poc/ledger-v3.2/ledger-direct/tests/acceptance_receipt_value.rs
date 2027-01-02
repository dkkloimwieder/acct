//! Acceptance tests for the value of a receipt and the stock unit of an item
//! (design-v3.2 §3.4), and for what an entry and a pool must keep (§3.5).
//!
//! The ledger records and posts exactly the value that a receipt sends, for every
//! method and on both hot paths, and the issues of a layer take that value out
//! again to the last millionth. A line with the wrong fields fails. The stock unit
//! of an item with entries cannot change, also not during a submission. The same is
//! true for the method of a pool. An entry without lines, or of a type that belongs to
//! the ledger, fails and writes nothing.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::time::Duration;

/// 1,000.00 for 3,000 kg of an item whose stock unit is the gram: 333.33 millionths
/// for one gram.
const QTY: i64 = 3_000_000;
const VALUE: i64 = 1_000_000_000;

async fn recorded(pool: &PgPool) -> (i64, Option<i64>) {
    sqlx::query_as("SELECT qty, value_amount FROM trx_line WHERE qty > 0 ORDER BY id LIMIT 1")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn every_method_keeps_the_exact_value() {
    let pool = connect_pool().await;
    for method in ["wac", "fifo", "lifo", "std", "specific"] {
        for staged in [false, true] {
            let tag = format!("{method} staged={staged}");
            reset_state(&pool).await;
            set_feed_required(&pool, false).await;
            let f = seed_fixture(&pool, method, "running_avg").await;
            if method == "std" {
                set_standard_cost(&pool, &f, 333).await;
            }
            create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
            let lines = json!([value_line(f.pool_id, "po_receipt_line", QTY, VALUE)]);
            if staged {
                enqueue(&pool, "po_receipt", 1, lines).await;
                assert_eq!(drain(&pool, 10).await, 1, "{tag}");
            } else {
                submit(&pool, "po_receipt", 1, lines).await.unwrap();
            }
            assert_eq!(recorded(&pool).await, (QTY, Some(VALUE)), "{tag}");

            // Specific stock leaves as one unit, the others in three parts.
            let parts = if method == "specific" { vec![QTY] } else { vec![1, 999_999, 2_000_000] };
            for (i, qty) in parts.iter().enumerate() {
                let line = line(f.pool_id, "inv_adjustment_line", -qty, 0);
                submit(&pool, "inv_adjustment", 10 + i as i64, json!([line])).await.unwrap();
            }
            let report = close_period(&pool, 1, "closer", true).await;
            assert_eq!(report["closed"], json!(true), "{tag}: {report}");
            assert_eq!(report["sweep"]["residue_abs_total"], json!(0), "{tag}");
            let (qty, _, value) = aggregate(&pool, f.pool_id).await.unwrap();
            assert_eq!((qty, value), (0, 0), "{tag}: an empty pool has no value");

            if method == "fifo" || method == "lifo" {
                let issued: i64 =
                    sqlx::query_scalar("SELECT sum(authoritative_value)::bigint FROM cost_settlement")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(issued, VALUE, "{tag}");
            }
            assert_eq!(inventory_balance(&pool).await, 0, "{tag}");
            let paid: i64 = sqlx::query_scalar(
                "SELECT sum(amount)::bigint FROM posting_line WHERE credit_account = $1",
            )
            .bind(AP_ACCT)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(paid, VALUE, "{tag}: the payables have the invoice value");
        }
    }
}

/// Receipts of one shipment in one submission share its value like receipts in
/// several submissions.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn transfer_receipts_of_one_document_share_the_exact_value() {
    let pool = connect_pool().await;
    for method in ["wac", "fifo", "lifo", "std"] {
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        for p in [1, 2] {
            let f = seed_pool(&pool, p, 1, p, method, "running_avg").await;
            if method == "std" {
                set_standard_cost(&pool, &f, 333).await;
            }
        }
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
        let bought = value_line(1, "po_receipt_line", 3, 1000);
        submit_line(&pool, "po_receipt", 1, T09, bought).await.unwrap();
        let s = ship_at(&pool, 1, 2, T10, 3).await.unwrap();
        let lines = json!([arrival_line(2, s, 1), arrival_line(2, s, 2)]);
        submit_at(&pool, "transfer_receipt", 3, T11, lines).await;
        let report = close_period(&pool, 1, "closer", true).await;
        assert_eq!(report["closed"], json!(true), "{method}: {report}");
        assert_eq!(report["sweep"]["residue_abs_total"], json!(0), "{method}");
        let value = if method == "std" { 999 } else { 1000 };
        let (qty, _, stock) = aggregate(&pool, 2).await.unwrap();
        assert_eq!((qty, stock), (3, value), "{method}");
        assert_eq!(aggregate(&pool, 1).await.unwrap().2, 0, "{method}");
    }

    // A specific pool takes one receipt, so the units go to three locations.
    reset_state(&pool).await;
    for p in 1..=4 {
        seed_pool(&pool, p, 1, p, "specific", "running_avg").await;
    }
    let bought = value_line(1, "po_receipt_line", 3, 1000);
    submit_line(&pool, "po_receipt", 1, T09, bought).await.unwrap();
    let s = ship_at(&pool, 1, 2, T10, 3).await.unwrap();
    let lines = json!([arrival_line(2, s, 1), arrival_line(3, s, 1), arrival_line(4, s, 1)]);
    submit_at(&pool, "transfer_receipt", 3, T11, lines).await;
    for (p, value) in [(2, 333), (3, 334), (4, 333)] {
        assert_eq!(aggregate(&pool, p).await, Some((1, value, value)));
    }
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_line_needs_exactly_its_fields() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    for (i, method) in ["wac", "fifo", "std"].iter().enumerate() {
        let id = i as i64 + 1;
        let f = seed_pool(&pool, id, id, id, method, "running_avg").await;
        if *method == "std" {
            set_standard_cost(&pool, &f, 100).await;
        }
    }
    let bad = |p: i64| -> Vec<(Value, &'static str)> {
        let line = |line_type: &str, rest: Value| {
            let mut line = json!({"pool_id": p, "line_type": line_type});
            line.as_object_mut().unwrap().extend(rest.as_object().unwrap().clone());
            line
        };
        vec![
            (line("po_receipt_line", json!({"qty": 5})), "LineValue"),
            (line("po_receipt_line", json!({"qty": 5, "value": null})), "LineValue"),
            (line("po_receipt_line", json!({"qty": 5, "value": -1})), "LineValue"),
            (line("inv_adjustment_line", json!({"qty": -5, "value": 0})), "LineValue"),
            (line("inv_adjustment_line", json!({"qty": -5, "value": 500})), "LineValue"),
            (line("po_receipt_line", json!({"qty": 0, "value": 500})), "LineValue"),
            (line("po_receipt_line", json!({"qty": 5, "value": 500, "unit_cost": 100})), "unit_cost"),
            (line("po_receipt_line", json!({"qty": 5, "unit_cost": 100})), "unit_cost"),
            (line("po_receipt_line", json!({"qty": 2.5, "value": 500})), "2.5"),
            (line("po_receipt_line", json!({"qty": 5, "value": 99.5})), "99.5"),
        ]
    };
    for p in 1..=3 {
        for (line, why) in bad(p) {
            let err = submit(&pool, "po_receipt", 1, json!([line])).await.unwrap_err();
            assert_eq!(sqlstate(&err), "22023", "{line}: {err}");
            assert!(err.to_string().contains(why), "{line}: {err}");
        }
        // Free goods, and a line that says nothing.
        let free = json!([value_line(p, "po_receipt_line", 5, 0),
                          {"pool_id": p, "line_type": "po_receipt_line", "qty": 0}]);
        submit(&pool, "po_receipt", p, free).await.unwrap();
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM trx_line").await, 3);
    assert_eq!(count(&pool, "SELECT count(*) FROM trx_line WHERE value_amount = 0").await, 3);

    // The table refuses the same lines from any other writer.
    for (qty, value) in [("5", "NULL"), ("5", "-1"), ("-5", "0"), ("0", "5")] {
        let insert = format!(
            "INSERT INTO trx_line (trx_id, pool_id, line_type, qty, unit_cost, value_amount, posted_at) \
             SELECT trx_id, pool_id, line_type, {qty}, 0, {value}, posted_at FROM trx_line LIMIT 1"
        );
        let err = sqlx::query(sqlx::AssertSqlSafe(insert)).execute(&pool).await.unwrap_err();
        assert!(err.to_string().contains("trx_line_value_amount"), "{qty} {value}: {err}");
    }
}

const TO_GRAM: &str = "UPDATE sku SET stock_unit = 'g' WHERE id = 1";

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_stock_unit_stays_after_the_first_entry() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    for p in [1, 2] {
        seed_pool(&pool, p, p, p, "fifo", "running_avg").await;
    }
    for sql in [
        "INSERT INTO sku (id, code, name) VALUES (7, 'SKU-7', 'no unit')",
        "INSERT INTO sku (id, code, name, stock_unit) VALUES (7, 'SKU-7', 'no unit', '')",
        "UPDATE sku SET stock_unit = '' WHERE id = 1",
    ] {
        assert!(sqlx::query(sql).execute(&pool).await.is_err(), "{sql}");
    }
    sqlx::query(TO_GRAM).execute(&pool).await.expect("no entry yet");

    // A submission that is not finished yet: the change waits for it, and fails.
    let mut open = pool.begin().await.unwrap();
    sqlx::query("SELECT ledger_submit_trx('po_receipt', 1, $1, $2::jsonb)")
        .bind(T09)
        .bind(json!([line(1, "po_receipt_line", 5, 100)]))
        .execute(&mut *open)
        .await
        .unwrap();
    let change = tokio::spawn({
        let pool = pool.clone();
        async move {
            sqlx::query("UPDATE sku SET stock_unit = 'kg' WHERE id = 1").execute(&pool).await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!change.is_finished(), "the change waits for the open submission");
    open.commit().await.unwrap();
    let err = change.await.unwrap().unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("StockUnit: item 1 has entries in the unit g"), "{err}");

    let err = sqlx::query("DELETE FROM sku WHERE id = 1").execute(&pool).await.unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    sqlx::query("UPDATE sku SET name = 'new name', stock_unit = 'g' WHERE id = 1")
        .execute(&pool)
        .await
        .expect("the same unit is no change");
    sqlx::query("UPDATE sku SET stock_unit = 'kg' WHERE id = 2")
        .execute(&pool)
        .await
        .expect("another item without entries");
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_entry_needs_a_line_and_a_type_of_a_caller() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let f = seed_pool(&pool, 1, 1, 1, "wac", "running_avg").await;
    let real = json!([line(f.pool_id, "po_receipt_line", 5, 100)]);
    let zero = json!({"pool_id": f.pool_id, "line_type": "po_receipt_line", "qty": 0});
    let bad = [
        ("po_receipt", json!([]), "EmptyEntry"),
        ("po_receipt", json!([zero, zero]), "EmptyEntry"),
        ("manual_adjustment", json!([value_line(1, "manual_adjustment_line", 0, 0)]), "EmptyEntry"),
        ("cost_adjustment", real.clone(), "EntryType"),
        ("revaluation_run", real.clone(), "StandardCost"),
        ("no_such_type", real.clone(), "EntryType"),
    ];
    for (trx_type, lines, why) in &bad {
        let err = submit(&pool, trx_type, 1, lines.clone()).await.unwrap_err();
        assert_eq!(sqlstate(&err), "22023", "{trx_type} {lines}: {err}");
        assert!(err.to_string().contains(why), "{trx_type} {lines}: {err}");
    }

    // The queue gives the same answers. Its column refuses an unknown type.
    for (trx_type, lines, _) in &bad[..5] {
        enqueue(&pool, trx_type, 1, lines.clone()).await;
    }
    assert_eq!(drain(&pool, 10).await, 5);
    let errors: Vec<(String, String)> =
        sqlx::query_as("SELECT status, error FROM ledger_inbox ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    for ((status, error), (trx_type, lines, why)) in errors.iter().zip(&bad) {
        assert_eq!(status, "failed", "{trx_type} {lines}");
        assert!(error.contains(why), "{trx_type} {lines}: {error}");
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 0);

    // The number is still free for the real entry.
    submit(&pool, "po_receipt", 1, real).await.expect("the real entry");
}

const TO_WAC: &str = "UPDATE pool SET method = 'wac' WHERE id = 1";

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_method_stays_after_the_first_entry() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    for p in [1, 2] {
        seed_pool(&pool, p, p, p, "fifo", "running_avg").await;
    }
    let submit_sql = "SELECT ledger_submit_trx('po_receipt', $1, $2, $3::jsonb)";

    // A change that is not finished yet: the submission waits, and uses the new method.
    let mut open = pool.begin().await.unwrap();
    sqlx::query("UPDATE pool SET method = 'std' WHERE id = 2").execute(&mut *open).await.unwrap();
    let entry = tokio::spawn({
        let pool = pool.clone();
        async move { submit(&pool, "po_receipt", 1, json!([line(2, "po_receipt_line", 5, 100)])).await }
    });
    wait_until_blocked(&pool, "ledger_submit_trx").await;
    open.commit().await.unwrap();
    let err = entry.await.unwrap().unwrap_err();
    assert!(err.to_string().contains("standard"), "a std pool needs its standard cost: {err}");

    // A submission that is not finished yet: the change waits for it, and fails.
    let mut open = pool.begin().await.unwrap();
    sqlx::query(submit_sql)
        .bind(2_i64)
        .bind(T09)
        .bind(json!([line(1, "po_receipt_line", 5, 100)]))
        .execute(&mut *open)
        .await
        .unwrap();
    let change = tokio::spawn({
        let pool = pool.clone();
        async move { sqlx::query(TO_WAC).execute(&pool).await }
    });
    wait_until_blocked(&pool, TO_WAC).await;
    open.commit().await.unwrap();
    let err = change.await.unwrap().unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("PoolMethod: pool 1 has entries"), "{err}");

    for column in ["sku_id", "location_id", "identity_key"] {
        let sql = format!("UPDATE pool SET {column} = 9 WHERE id = 1");
        let err = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&pool).await.unwrap_err();
        assert!(err.to_string().contains("PoolMethod"), "{column}: {err}");
    }
    sqlx::query("UPDATE pool SET method = 'fifo', provisional_basis = 'last_purchase' WHERE id = 1")
        .execute(&pool)
        .await
        .expect("the same method is no change, and the basis can change");

    // A snapshot from before the first entry does not get around the rule.
    let mut old = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *old).await.unwrap();
    let err = sqlx::query(TO_WAC).execute(&mut *old).await.unwrap_err();
    assert!(err.to_string().contains("IsolationLevel"), "{err}");
}
