//! The period weighted average (design-v3.2 §5.1c): one average for each number
//! of days or each accounting period, the configuration of the range, and the
//! manual cost adjustment.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

const JUNE: (&str, &str) = ("2026-06-01", "2026-06-30");
const JULY: (&str, &str) = ("2026-07-01", "2026-07-31");

fn at(day: &str) -> String {
    format!("{day}T10:00:00+00:00")
}

/// An average cost pool with the range, and the open periods June and July.
async fn setup(range: &str) -> (PgPool, i64) {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    create_period(&pool, 1, JUNE.0, JUNE.1).await;
    create_period(&pool, 2, JULY.0, JULY.1).await;
    set_average_range(&pool, f.sku_id, "-infinity", range).await.unwrap();
    (pool, f.pool_id)
}

async fn value_of(pool: &PgPool, issue: i64) -> i64 {
    sqlx::query_scalar(
        "SELECT authoritative_value FROM cost_settlement WHERE depletion_trx_line_id = $1 \
          ORDER BY recalc_generation DESC LIMIT 1",
    )
    .bind(issue)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Run the worker until the queue is empty. Fails if no pool was queued.
async fn recost(pool: &PgPool) -> Vec<Value> {
    let passes = drain_recalc(pool).await;
    assert!(!passes.is_empty(), "the change must queue the pool");
    passes
}

/// One average for the month: a receipt after the issue changes the issue. The
/// next pass reads only the open range, and a later month starts from the stock.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn all_issues_of_a_period_get_one_average() {
    let (pool, p) = setup("period").await;
    receipt_at(&pool, p, 1, &at("2026-06-02"), 10, 100).await;
    let first = deplete_at(&pool, p, 2, &at("2026-06-03"), 5).await;
    settle_pool(&pool, p).await;
    assert_eq!(value_of(&pool, first).await, 500);

    receipt_at(&pool, p, 3, &at("2026-06-20"), 10, 200).await;
    let second = deplete_at(&pool, p, 4, &at("2026-06-25"), 5).await;
    settle_pool(&pool, p).await;
    // (1,000 + 2,000) / 20 = 150 for both issues.
    assert_eq!((value_of(&pool, first).await, value_of(&pool, second).await), (750, 750));
    assert_eq!(aggregate(&pool, p).await, Some((10, 150, 1500)));
    assert_average_settled(&pool, p, "June").await;
    assert_eq!(misdated_corrections(&pool).await, 0);
    assert_eq!(settle_pool(&pool, p).await["settlements_written"], json!(0), "no change, no write");

    // July: (1,500 + 10 × 450) / 20 = 300. June keeps its cost.
    let july = deplete_at(&pool, p, 5, &at("2026-07-02"), 2).await;
    receipt_at(&pool, p, 6, &at("2026-07-03"), 10, 450).await;
    mark_dirty(&pool, p).await;
    let pass = recalc_step(&pool).await;
    assert_eq!((&pass["full_replay"], &pass["events"]), (&json!(false), &json!(6)), "{pass}");
    assert_eq!(value_of(&pool, july).await, 600);
    assert_eq!(value_of(&pool, first).await, 750);

    receipt_at(&pool, p, 7, &at("2026-07-04"), 20, 300).await;
    mark_dirty(&pool, p).await;
    let pass = recalc_step(&pool).await;
    assert_eq!((&pass["full_replay"], &pass["events"]), (&json!(false), &json!(3)), "{pass}");
    assert_average_settled(&pool, p, "July").await;
}

/// The last range of June is short, and July starts a new one.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_range_stops_at_the_end_of_the_accounting_period() {
    for (range, tuesday, wednesday) in [("7", 200, 380), ("1", 200, 380), ("period", 200, 290)]
    {
        let (pool, p) = setup(range).await;
        receipt_at(&pool, p, 1, &at("2026-06-29"), 4, 100).await;
        let june = deplete_at(&pool, p, 2, &at("2026-06-30"), 2).await;
        let july = deplete_at(&pool, p, 3, &at("2026-07-01"), 2).await;
        // 2 left at 100 and 18 at 200: 3,800 / 20 = 190.
        receipt_at(&pool, p, 4, &at("2026-07-01"), 18, 200).await;
        // Only the accounting period shares this one: 5,800 / 40 = 145.
        receipt_at(&pool, p, 5, &at("2026-07-20"), 20, 100).await;
        settle_pool(&pool, p).await;
        assert_eq!(value_of(&pool, june).await, tuesday, "{range}");
        assert_eq!(value_of(&pool, july).await, wednesday, "{range}");
        assert_average_settled(&pool, p, range).await;
    }
}

/// The range belongs to the item, and changes only on the first day of an open
/// accounting period.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_range_changes_only_on_the_first_day_of_an_open_period() {
    let (pool, p) = setup("moving").await;
    // A second location of the same item.
    seed_pool(&pool, 2, 1, 2, "wac", "running_avg").await;
    let mut july = Vec::new();
    for pid in [p, 2] {
        receipt_at(&pool, pid, pid * 10, &at("2026-06-29"), 10, 100).await;
        july.push(deplete_at(&pool, pid, pid * 10 + 1, &at("2026-07-06"), 5).await);
        receipt_at(&pool, pid, pid * 10 + 2, &at("2026-07-08"), 10, 400).await;
        settle_pool(&pool, pid).await;
    }
    for &issue in &july {
        assert_eq!(value_of(&pool, issue).await, 500, "moving");
    }

    for from in ["-infinity", "2026-07-02", "2026-08-01"] {
        let err = set_average_range(&pool, 1, from, "10").await.unwrap_err();
        assert_eq!(sqlstate(&err), "55000", "{from}: {err}");
        assert!(err.to_string().contains("AverageRange:"), "{err}");
    }
    assert!(drain_recalc(&pool).await.is_empty(), "a refused change queues nothing");

    // July 1 to 10: (1,000 + 4,000) / 20 = 250, at both locations.
    set_average_range(&pool, 1, "2026-07-01", "10").await.unwrap();
    recost(&pool).await;
    for (pid, &issue) in [p, 2].into_iter().zip(&july) {
        assert_eq!(value_of(&pool, issue).await, 1250, "10 days");
        assert_average_settled(&pool, pid, "10 days").await;
    }
    // A wrong choice can be changed or deleted while the period is open.
    set_average_range(&pool, 1, "2026-07-01", "1").await.unwrap();
    recost(&pool).await;
    assert_eq!(value_of(&pool, july[0]).await, 500, "1 day");
    sqlx::query("DELETE FROM average_cost_range WHERE effective_from = '2026-07-01'")
        .execute(&pool)
        .await
        .unwrap();
    recost(&pool).await;
    assert_average_settled(&pool, p, "moving again").await;

    // After the close of June and July, every change of them is refused.
    set_average_range(&pool, 1, "2026-07-01", "period").await.unwrap();
    for id in [1, 2] {
        let report = close_period(&pool, id, "closer", true).await;
        assert_eq!(report["closed"], json!(true), "{report}");
    }
    assert_eq!(value_of(&pool, july[0]).await, 1250, "the close uses the new range");
    for sql in [
        "INSERT INTO average_cost_range VALUES (1, '2026-06-01', 'period')",
        "UPDATE average_cost_range SET average_range = 'moving' WHERE effective_from = '2026-07-01'",
        "UPDATE average_cost_range SET effective_from = '2026-08-01' \
          WHERE effective_from = '2026-07-01'",
        "DELETE FROM average_cost_range WHERE effective_from = '2026-07-01'",
    ] {
        let err = sqlx::query(sql).execute(&pool).await.unwrap_err();
        assert_eq!(sqlstate(&err), "55000", "{sql}: {err}");
    }
}

/// A range has any number of days. The first one starts on the first day of the
/// period, and the last one stops at the end of the period.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn ranges_count_from_the_start_of_the_period() {
    let (pool, _) = setup("10").await;
    let start_of = |day: &str| {
        sqlx::query_scalar::<_, String>(
            "SELECT (average_range_start(1, $1::timestamptz) AT TIME ZONE 'UTC')::date::text",
        )
        .bind(at(day))
        .fetch_one(&pool)
    };
    for (day, start) in [
        ("2026-05-20", "-infinity"), // no period, and no earlier one
        ("2026-06-01", "2026-06-01"),
        ("2026-06-10", "2026-06-01"),
        ("2026-06-11", "2026-06-11"),
        ("2026-06-30", "2026-06-21"),
        ("2026-07-01", "2026-07-01"),
        ("2026-07-30", "2026-07-21"),
        ("2026-07-31", "2026-07-31"),
        ("2026-08-12", "2026-08-11"), // no period: counted from the end of July
    ] {
        assert_eq!(start_of(day).await.unwrap(), start, "{day}");
    }
    for bad in ["'days', now(), NULL", "'days', now(), 0", "'days', now(), -3", "'period', now(), 7"] {
        let sql = format!("INSERT INTO average_cost_range VALUES (2, '-infinity', {bad})");
        let err = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&pool).await.unwrap_err();
        assert_eq!(sqlstate(&err), "23514", "{bad}: {err}");
    }
}

/// Entries can arrive before their accounting period exists. The new period moves
/// the limit of the range, and the pool is costed again.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_new_accounting_period_splits_the_open_range() {
    let (pool, p) = setup("period").await;
    receipt_at(&pool, p, 1, &at("2026-08-03"), 10, 100).await;
    let august = deplete_at(&pool, p, 2, &at("2026-08-04"), 5).await;
    receipt_at(&pool, p, 3, &at("2026-09-02"), 10, 200).await;
    settle_pool(&pool, p).await;
    assert_eq!(value_of(&pool, august).await, 750, "no period covers these dates");

    create_period(&pool, 3, "2026-08-01", "2026-08-31").await;
    recost(&pool).await;
    assert_eq!(value_of(&pool, august).await, 500);
    assert_average_settled(&pool, p, "August").await;
    sqlx::query("DELETE FROM accounting_period WHERE id = 3").execute(&pool).await.unwrap();
    recost(&pool).await;
    assert_average_settled(&pool, p, "without August").await;

    // A period for dates that a close already covers cannot move a limit.
    create_period(&pool, 5, "2026-10-01", "2026-10-31").await;
    for id in [1, 2, 5] {
        assert_eq!(close_period(&pool, id, "closer", true).await["closed"], json!(true));
    }
    let err = sqlx::query(
        "INSERT INTO accounting_period (id, start_date, end_date, state) \
         VALUES (4, '2026-09-01', '2026-09-30', 'open')",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("changes the average cost of closed entries"), "{err}");
}

/// An adjustment revalues every issue of its range and the closing stock, also
/// the issues before it.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_manual_adjustment_revalues_the_whole_range() {
    let (pool, p) = setup("period").await;
    let june = {
        receipt_at(&pool, p, 1, &at("2026-06-10"), 20, 100).await;
        deplete_at(&pool, p, 2, &at("2026-06-11"), 10).await
    };
    let july = [
        deplete_at(&pool, p, 3, &at("2026-07-02"), 2).await,
        deplete_at(&pool, p, 4, &at("2026-07-20"), 3).await,
    ];
    settle_pool(&pool, p).await;

    adjust_at(&pool, p, 1, &at("2026-07-10"), 500).await.unwrap();
    let journal: (i64, i64, i64, String) = sqlx::query_as(
        "SELECT amount, debit_account, credit_account, event_type::text FROM posting_line \
          WHERE event_type = 'adjustment'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(journal, (500, INV_ACCT, ADJ_ACCT, "adjustment".into()));
    settle_pool(&pool, p).await;
    // July opens with 10 worth 1,000, so the average is 1,500 / 10 = 150.
    assert_eq!(value_of(&pool, june).await, 1000, "June does not change");
    assert_eq!([value_of(&pool, july[0]).await, value_of(&pool, july[1]).await], [300, 450]);
    assert_eq!(aggregate(&pool, p).await, Some((5, 150, 750)));
    assert_average_settled(&pool, p, "plus 500").await;

    // Through the staging table, and with a negative value: 700 / 10 = 70.
    enqueue(&pool, "manual_adjustment", 2, json!([adjustment_line(p, -1)])).await;
    sqlx::query("UPDATE ledger_inbox SET lines = $1, posted_at = '2026-07-31T23:59:59Z'")
        .bind(json!([adjustment_line(p, -800)]))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(drain(&pool, 10).await, 1);
    settle_pool(&pool, p).await;
    assert_eq!([value_of(&pool, july[0]).await, value_of(&pool, july[1]).await], [140, 210]);
    assert_average_settled(&pool, p, "minus 800").await;
}

#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_adjustment_needs_a_period_average() {
    let (pool, p) = setup("moving").await;
    seed_pool(&pool, 2, 2, 2, "fifo", "running_avg").await;
    receipt_at(&pool, p, 1, &at("2026-06-10"), 10, 100).await;
    receipt_at(&pool, 2, 2, &at("2026-06-10"), 10, 100).await;
    for pid in [p, 2] {
        let err = adjust_at(&pool, pid, 9, &at("2026-07-10"), 50).await.unwrap_err();
        assert_eq!(sqlstate(&err), "22023");
        assert!(err.to_string().contains("no period weighted average on 2026-07-10"), "{err}");
    }
    set_average_range(&pool, 1, "2026-07-01", "1").await.unwrap();
    assert!(adjust_at(&pool, p, 9, &at("2026-06-30"), 50).await.is_err(), "June is moving");
    for bad in [
        json!({"pool_id": p, "line_type": "manual_adjustment_line", "qty": 1, "unit_cost": 0, "value": 5}),
        json!({"pool_id": p, "line_type": "manual_adjustment_line", "qty": 0, "unit_cost": 3, "value": 5}),
        json!({"pool_id": p, "line_type": "inv_adjustment_line", "qty": 0, "unit_cost": 0, "value": 5}),
    ] {
        let err = submit(&pool, "manual_adjustment", 9, json!([bad])).await.unwrap_err();
        assert_eq!(sqlstate(&err), "22023", "{err}");
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM trx WHERE trx_type = 'manual_adjustment'").await, 0);

    // The item cannot go back to the moving average under an adjustment.
    adjust_at(&pool, p, 9, &at("2026-07-10"), 50).await.unwrap();
    let err = set_average_range(&pool, 1, "2026-07-01", "moving").await.unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("has the manual cost adjustment"), "{err}");
    set_average_range(&pool, 1, "2026-07-01", "period").await.unwrap();
}

/// A range without quantity cannot carry a value. The period does not close until
/// the adjustment is reversed or stock arrives, and force does not help.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_adjustment_without_stock_blocks_the_close() {
    let (pool, p) = setup("1").await;
    receipt_at(&pool, p, 1, &at("2026-06-10"), 10, 100).await;
    deplete_at(&pool, p, 2, &at("2026-06-11"), 10).await;
    let close = |id: i64| {
        sqlx::query_scalar::<_, Value>("SELECT ledger_close_period($1, 'closer', true)")
            .bind(id)
            .fetch_one(&pool)
    };

    adjust_at(&pool, p, 3, &at("2026-06-20"), 70).await.unwrap();
    let err = close(1).await.unwrap_err();
    assert_eq!(sqlstate(&err), "55000");
    assert!(err.to_string().contains("UnappliedAdjustment: pool 1"), "{err}");
    adjust_at(&pool, p, 4, &at("2026-06-20"), -70).await.unwrap();

    // An open value of the next period does not block June.
    adjust_at(&pool, p, 5, &at("2026-07-15"), 40).await.unwrap();
    assert_eq!(close(1).await.unwrap()["closed"], json!(true));
    assert_average_settled(&pool, p, "June closed").await;
    assert!(close(2).await.unwrap_err().to_string().contains("UnappliedAdjustment"));
    receipt_at(&pool, p, 6, &at("2026-07-15"), 4, 10).await;
    let report = close(2).await.unwrap();
    assert_eq!(report["sweep"]["residue_abs_total"], json!(0));
    assert_average_settled(&pool, p, "July closed").await;
    assert_eq!(aggregate(&pool, p).await, Some((4, 20, 80)));
}

/// A range change and a pass can run at the same time. The pass never publishes a
/// cost from the old range as final. This is also true if the pass already holds
/// the request of an earlier change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_range_change_during_a_pass_is_not_lost() {
    for first_pass in [true, false] {
        for (pass_first, pending) in [(true, false), (false, false), (true, true), (false, true)] {
            let tag = format!("first_pass={first_pass} pass_first={pass_first} pending={pending}");
            let (pool, p) = setup("moving").await;
            receipt_at(&pool, p, 1, &at("2026-07-06"), 10, 100).await;
            let issue = deplete_at(&pool, p, 2, &at("2026-07-07"), 5).await;
            receipt_at(&pool, p, 3, &at("2026-07-08"), 10, 400).await;
            if !first_pass {
                settle_pool(&pool, p).await;
                receipt_at(&pool, p, 4, &at("2026-07-09"), 1, 100).await;
            }
            mark_dirty(&pool, p).await;
            if pending {
                set_average_range(&pool, 1, "2026-07-01", "1").await.unwrap();
            }

            let pass = "SELECT ledger_recalc_step()";
            let change = "INSERT INTO average_cost_range VALUES (1, '2026-07-01', 'period') \
                          ON CONFLICT (sku_id, effective_from) DO UPDATE \
                             SET average_range = 'period', range_days = NULL";
            let (held, blocked) = if pass_first { (pass, change) } else { (change, pass) };
            let mut open = pool.begin().await.unwrap();
            sqlx::query(held).execute(&mut *open).await.unwrap();
            let other = connect_pool().await;
            let waiter = tokio::spawn(async move { sqlx::query(blocked).execute(&other).await });
            loop {
                let waiting = count(
                    &pool,
                    "SELECT count(*) FROM pg_stat_activity \
                      WHERE datname = current_database() AND wait_event_type = 'Lock' \
                        AND (query LIKE '%ledger_recalc_step()%' \
                             OR query LIKE 'INSERT INTO average_cost_range%')",
                )
                .await;
                if waiting > 0 {
                    break;
                }
                assert!(!waiter.is_finished(), "{tag}: the second transaction must wait");
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            open.commit().await.unwrap();
            waiter.await.unwrap().unwrap();

            drain_recalc(&pool).await;
            let expected = if first_pass { 1250 } else { 1214 };
            assert_eq!(value_of(&pool, issue).await, expected, "{tag}");
            assert_average_settled(&pool, p, &tag).await;
        }
    }
}
