//! Acceptance tests for a change of the standard cost (design-v3.2 §5.1e).

mod common;

use common::*;
use serde_json::json;
use sqlx::PgPool;
use std::time::Duration;

const REVAL_ACCT: i64 = 500;
const TRANSIT_ACCT: i64 = 600;
const COGS_ACCT: i64 = 700;

const JUN30: &str = "2026-06-30T12:00:00+00:00";
const JUL01: &str = "2026-07-01T00:00:00+00:00";
const JUL02: &str = "2026-07-02T12:00:00+00:00";
const JUL05: &str = "2026-07-05T00:00:00+00:00";
const JUL06: &str = "2026-07-06T12:00:00+00:00";

/// One standard cost pool for each `(pool_id, location_id, standard cost)` of
/// item 1, with a separate account for each purpose.
async fn seed(pool: &PgPool, pools: &[(i64, i64, i64)]) {
    reset_state(pool).await;
    for &(id, location, cost) in pools {
        let f = seed_pool(pool, id, 1, location, "std", "running_avg").await;
        set_standard_cost(pool, &f, cost).await;
    }
    sqlx::query(
        "INSERT INTO account (id, code, name, type) VALUES \
           (500, 'REVAL', 'REVAL', 'expense'), (600, 'TRANSIT', 'TRANSIT', 'asset'), \
           (700, 'COGS', 'COGS', 'expense')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE posting_account_map SET revaluation_credit = 500, transfer_credit = 600, \
                adjustment_credit = 700",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// The debit balance of an account on one day, or of all days.
async fn on_day(pool: &PgPool, account: i64, day: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(sum(CASE WHEN debit_account = $1 THEN amount ELSE 0 END \
                           - CASE WHEN credit_account = $1 THEN amount ELSE 0 END), 0)::bigint \
           FROM posting_line \
          WHERE $2 = 'all' OR (posted_at AT TIME ZONE 'UTC')::date::text = $2",
    )
    .bind(account)
    .bind(day)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn journal_size(pool: &PgPool) -> i64 {
    count(pool, "SELECT count(*) FROM posting_line").await
}

/// The example of the paper: a change that is entered late.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_change_revalues_the_stock_and_corrects_later_entries() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    let receipt = receipt_at(&pool, 1, 2, JUL02, 5, 110).await;
    let issue = deplete_at(&pool, 1, 3, JUL02, 4).await;
    let id = change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap();

    assert_eq!(aggregate(&pool, 1).await, Some((11, 120, 1320)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 1320);
    assert_eq!(on_day(&pool, INV_ACCT, "2026-07-01").await, 200);
    assert_eq!(on_day(&pool, REVAL_ACCT, "2026-07-01").await, -200);
    // 5 x (110 - 120), and 4 x 120.
    assert_eq!(on_day(&pool, VAR_ACCT, "2026-07-02").await, -50);
    assert_eq!(on_day(&pool, COGS_ACCT, "2026-07-02").await, 480);

    // Each correction names its entry and its change, and has the date of the entry.
    let lines: Vec<(Option<i64>, i64, i64)> = sqlx::query_as(
        "SELECT l.source_trx_line_id, l.qty, l.unit_cost FROM trx_line l JOIN trx t ON t.id = l.trx_id \
          WHERE t.trx_type = 'revaluation_run' AND t.source_id = $1 ORDER BY l.id",
    )
    .bind(id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(lines, vec![(None, 0, 120), (Some(receipt), 5, 120), (Some(issue), -4, 120)]);
    assert_eq!(misdated_corrections(&pool).await, 0);

    // The empty pool keeps no value.
    deplete_at(&pool, 1, 4, JUL06, 11).await;
    assert_eq!(aggregate(&pool, 1).await, Some((0, 120, 0)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 0);
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_late_entry_uses_the_cost_of_its_own_date() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap();
    change_standard_cost(&pool, 1, 1, 90, JUL05).await.unwrap();

    let late = receipt_at(&pool, 1, 2, JUN30, 5, 103).await;
    let postings: Vec<(String, i64, i64, i64, String)> = sqlx::query_as(
        "SELECT event_type::text, amount, debit_account, credit_account, \
                (posted_at AT TIME ZONE 'UTC')::date::text \
           FROM posting_line WHERE trx_line_id = $1 ORDER BY id",
    )
    .bind(late)
    .fetch_all(&pool)
    .await
    .unwrap();
    let p = |e: &str, a, d, c, on: &str| (e.to_string(), a, d, c, on.to_string());
    assert_eq!(
        postings,
        vec![
            p("inventory_receipt", 500, INV_ACCT, AP_ACCT, "2026-06-30"),
            p("variance", 15, VAR_ACCT, AP_ACCT, "2026-06-30"),
            p("revaluation", 100, INV_ACCT, REVAL_ACCT, "2026-07-01"),
            p("revaluation", 150, REVAL_ACCT, INV_ACCT, "2026-07-05"),
        ]
    );
    assert_eq!(aggregate(&pool, 1).await, Some((15, 90, 1350)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 1350);

    // The staging path uses the same rule.
    sqlx::query(
        "INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines) \
         VALUES ('inv_adjustment', 3, $1::timestamptz, $2)",
    )
    .bind(JUL02)
    .bind(json!([line(1, "inv_adjustment_line", -2, 0)]))
    .execute(&pool)
    .await
    .unwrap();
    drain(&pool, 10).await;
    assert_eq!(on_day(&pool, COGS_ACCT, "2026-07-02").await, 240);
    assert_eq!(aggregate(&pool, 1).await, Some((13, 90, 1170)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 1170);
}

/// A change between two others ends at the next one, and a second change with the
/// same start replaces the first.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_change_stops_at_the_next_one_and_can_be_replaced() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    deplete_at(&pool, 1, 2, JUL02, 3).await;
    change_standard_cost(&pool, 1, 1, 150, JUL05).await.unwrap();
    deplete_at(&pool, 1, 3, JUL06, 1).await;

    for (cost, start, cogs) in [(130, 300, 390), (80, -200, 240), (100, 0, 300)] {
        change_standard_cost(&pool, 1, 1, cost, JUL01).await.unwrap();
        assert_eq!(on_day(&pool, INV_ACCT, "2026-07-01").await, start, "{cost}");
        assert_eq!(on_day(&pool, COGS_ACCT, "2026-07-02").await, cogs, "{cost}");
        // Seven pieces go from this cost to 150.
        assert_eq!(on_day(&pool, INV_ACCT, "2026-07-05").await, 7 * (150 - cost), "{cost}");
        assert_eq!(on_day(&pool, COGS_ACCT, "2026-07-06").await, 150, "{cost}");
        assert_eq!(aggregate(&pool, 1).await, Some((6, 150, 900)));
    }
    // The same call again posts nothing.
    let before = journal_size(&pool).await;
    change_standard_cost(&pool, 1, 1, 100, JUL01).await.unwrap();
    assert_eq!(journal_size(&pool).await, before);
}

/// An entry at the exact start has the new cost, and one microsecond earlier the
/// old one.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_start_belongs_to_the_new_cost() {
    let pool = connect_pool().await;
    let just_before = "2026-06-30T23:59:59.999999+00:00";
    for change_first in [true, false] {
        seed(&pool, &[(1, 1, 100)]).await;
        receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
        if change_first {
            change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap();
        }
        deplete_at(&pool, 1, 2, just_before, 1).await;
        deplete_at(&pool, 1, 3, JUL01, 1).await;
        if !change_first {
            change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap();
        }
        assert_eq!(on_day(&pool, COGS_ACCT, "2026-06-30").await, 100);
        assert_eq!(on_day(&pool, COGS_ACCT, "2026-07-01").await, 120);
        assert_eq!(on_day(&pool, REVAL_ACCT, "all").await, -180);
    }
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_change_of_the_sender_corrects_the_transfer_receipts() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100), (2, 2, 130)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    let shipment = ship_at(&pool, 1, 2, JUL02, 6).await.unwrap();
    arrive_at(&pool, 2, 3, JUL02, shipment, 2).await.unwrap();
    change_standard_cost(&pool, 1, 1, 110, JUL01).await.unwrap();
    // 2 x (110 - 130) for the corrected receipt.
    assert_eq!(on_day(&pool, VAR_ACCT, "2026-07-02").await, -40);
    assert_eq!(on_day(&pool, TRANSIT_ACCT, "all").await, 4 * 110);
    // The next receipts take the corrected cost of the shipment.
    arrive_at(&pool, 2, 4, JUL06, shipment, 4).await.unwrap();
    assert_eq!(on_day(&pool, TRANSIT_ACCT, "all").await, 0);
    assert_eq!(on_day(&pool, VAR_ACCT, "2026-07-06").await, -80);

    // A change of the receiver moves its stock and its variance, and not transit.
    change_standard_cost(&pool, 1, 2, 100, JUL01).await.unwrap();
    assert_eq!(on_day(&pool, TRANSIT_ACCT, "all").await, 0);
    assert_eq!(on_day(&pool, VAR_ACCT, "all").await, 6 * (110 - 100));
    assert_eq!(aggregate(&pool, 2).await, Some((6, 100, 600)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 4 * 110 + 600);
    assert_eq!(misdated_corrections(&pool).await, 0);
}

/// Two standard cost pools of one item and location, which also exchange goods.
/// A pool with another method and a pool at another location do not change.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_change_covers_every_pool_of_the_item_and_location() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100), (3, 2, 100)]).await;
    sqlx::query(
        "INSERT INTO pool (id, sku_id, location_id, identity_key, method, provisional_basis) \
         VALUES (2, 1, 1, 7, 'std', 'running_avg'), (4, 1, 1, 8, 'wac', 'running_avg')",
    )
    .execute(&pool)
    .await
    .unwrap();
    for p in 1..=4 {
        receipt_at(&pool, p, p, JUN30, 10, 100).await;
    }
    let shipment = ship_at(&pool, 1, 11, JUL02, 4).await.unwrap();
    arrive_at(&pool, 2, 12, JUL02, shipment, 4).await.unwrap();
    change_standard_cost(&pool, 1, 1, 105, JUL01).await.unwrap();
    assert_eq!(aggregate(&pool, 1).await, Some((6, 105, 630)));
    assert_eq!(aggregate(&pool, 2).await, Some((14, 105, 1470)));
    assert_eq!(aggregate(&pool, 3).await, Some((10, 100, 1000)));
    assert_eq!(aggregate(&pool, 4).await, Some((10, 100, 1000)));
    assert_eq!(on_day(&pool, INV_ACCT, "all").await, 4100);
    assert_eq!(on_day(&pool, REVAL_ACCT, "all").await, -100);
    assert_eq!(on_day(&pool, VAR_ACCT, "all").await, 0);
    assert_eq!(on_day(&pool, TRANSIT_ACCT, "all").await, 0);
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn closed_and_future_starts_are_rejected() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    set_feed_required(&pool, false).await;
    create_period(&pool, 1, "2026-06-01", "2026-06-30").await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    assert_eq!(close_period(&pool, 1, "test", true).await["closed"], json!(true));
    let before = journal_size(&pool).await;

    let err = change_standard_cost(&pool, 1, 1, 120, JUN30).await.unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("PeriodClosed:"), "{err}");
    let err = change_standard_cost(&pool, 1, 1, 120, "2999-01-01T00:00:00Z").await.unwrap_err();
    assert_eq!(sqlstate(&err), "22023");
    assert!(err.to_string().contains("StandardCost:"), "{err}");
    let err = change_standard_cost(&pool, 1, 1, -1, JUL01).await.unwrap_err();
    assert_eq!(sqlstate(&err), "23514");
    assert_eq!(journal_size(&pool).await, before);
    assert_eq!(count(&pool, "SELECT count(*) FROM standard_cost").await, 1);

    // The first moment of the open period is possible, and June stays as it is.
    change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap();
    assert_eq!(on_day(&pool, INV_ACCT, "2026-06-30").await, 1000);
    assert_eq!(aggregate(&pool, 1).await, Some((10, 120, 1200)));
}

/// The database keeps the history, and it does not accept a later standard cost
/// without its revaluation.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_table_rejects_direct_changes() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    for (sql, state) in [
        ("UPDATE standard_cost SET unit_cost = 120", "55006"),
        ("DELETE FROM standard_cost", "55006"),
        ("INSERT INTO standard_cost (sku_id, location_id, unit_cost) VALUES (1, 1, 120)", "23505"),
        (
            "INSERT INTO standard_cost (sku_id, location_id, unit_cost, start_at) \
             VALUES (1, 1, 120, '2026-07-01')",
            "55000",
        ),
        (
            "INSERT INTO standard_cost (sku_id, location_id, unit_cost, start_at) \
             VALUES (1, 2, 120, '2026-07-01')",
            "22023",
        ),
    ] {
        let err = sqlx::query(sql).execute(&pool).await.unwrap_err();
        assert_eq!(sqlstate(&err), state, "{sql}: {err}");
    }
    for (trx_type, line_type, qty) in
        [("revaluation_run", "po_receipt_line", 1), ("po_receipt", "revaluation_line", 1)]
    {
        let res = submit_line(&pool, trx_type, 9, JUL02, line(1, line_type, qty, 5)).await;
        assert_eq!(sqlstate(&res.unwrap_err()), "22023", "{trx_type} {line_type}");
    }
    assert_eq!(aggregate(&pool, 1).await, Some((10, 100, 1000)));
}

/// The first standard cost is valid for all dates. Without a standard cost pool, a
/// change only adds the cost, and a FIFO shortage reads it by date.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_first_cost_has_no_start_and_a_shortage_reads_the_cost_by_date() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    seed_pool(&pool, 1, 1, 1, "fifo", "standard").await;
    change_standard_cost(&pool, 1, 1, 100, JUL05).await.unwrap();
    change_standard_cost(&pool, 1, 1, 120, JUL05).await.unwrap();
    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 0);
    for (id, at, cost) in [(1, JUN30, 100), (2, JUL06, 120)] {
        let issue = deplete_at(&pool, 1, id, at, 1).await;
        let observed: i64 = sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE id = $1")
            .bind(issue)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(observed, cost, "{at}");
    }
}

/// A change waits for an arrival that is under way, and then corrects it. An
/// arrival that waits for a change reads the new cost.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_change_and_an_arrival_at_the_same_time_agree() {
    let pool = connect_pool().await;
    for arrival_first in [true, false] {
        seed(&pool, &[(1, 1, 100), (2, 2, 130)]).await;
        receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
        let shipment = ship_at(&pool, 1, 2, JUL02, 6).await.unwrap();
        let arrival = "SELECT ledger_submit_trx('transfer_receipt', 3, $1, $2)";
        let change = "SELECT ledger_change_standard_cost(1, 1, 110, $1)";
        let lines = json!([arrival_line(2, shipment, 6)]);

        let mut first = pool.begin().await.unwrap();
        let other = pool.clone();
        let second = if arrival_first {
            sqlx::query(arrival).bind(JUL06).bind(&lines).execute(&mut *first).await.unwrap();
            tokio::spawn(async move { sqlx::query(change).bind(JUL01).execute(&other).await })
        } else {
            sqlx::query(change).bind(JUL01).execute(&mut *first).await.unwrap();
            tokio::spawn(
                async move { sqlx::query(arrival).bind(JUL06).bind(lines).execute(&other).await },
            )
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!second.is_finished(), "the second call waits for the first");
        first.commit().await.unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(on_day(&pool, TRANSIT_ACCT, "all").await, 0, "{arrival_first}");
        assert_eq!(on_day(&pool, VAR_ACCT, "all").await, 6 * (110 - 130), "{arrival_first}");
    }
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_correction_needs_the_variance_account() {
    let pool = connect_pool().await;
    seed(&pool, &[(1, 1, 100)]).await;
    receipt_at(&pool, 1, 1, JUN30, 10, 100).await;
    sqlx::query("UPDATE posting_account_map SET variance_acct = NULL").execute(&pool).await.unwrap();
    let err = change_standard_cost(&pool, 1, 1, 120, JUL01).await.unwrap_err();
    assert_eq!(sqlstate(&err), "22000", "{err}");
    assert_eq!(count(&pool, "SELECT count(*) FROM standard_cost").await, 1);
}
