//! Acceptance tests for `ledger_reopen_period` (design-v3.2 §7.5).
//!
//! Cases pin: the repair of a period that closed without an entry that the feed
//! never delivered, with a later period closed too; a missing document for every
//! method; the order rule and the record, also against a direct UPDATE; the
//! refusals; and the locks between a reopen, a close and a recalculation.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

const NEXT_START: &str = "2026-07-12";
const NEXT_END: &str = "2026-07-31";

async fn try_reopen(
    pool: &PgPool,
    id: i64,
    actor: Option<&str>,
    reason: Option<&str>,
) -> Result<Value, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_reopen_period($1, $2, $3)")
        .bind(id)
        .bind(actor)
        .bind(reason)
        .fetch_one(pool)
        .await
}

async fn variance_balance(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(sum(CASE WHEN debit_account = $1 THEN amount ELSE -amount END), 0)::bigint \
           FROM posting_line WHERE $1 IN (debit_account, credit_account)",
    )
    .bind(VAR_ACCT)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Wait until a session of `sql_prefix` waits for a lock.
async fn wait_until_blocked(pool: &PgPool, sql_prefix: &str) {
    for _ in 0..250 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
              WHERE datname = current_database() AND wait_event_type = 'Lock' \
                AND starts_with(query, $1) AND pid <> pg_backend_pid()",
        )
        .bind(sql_prefix)
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("{sql_prefix} never waited for a lock");
}

/// The case from §7.3. A receipt of the first period never reaches the engine,
/// and both periods close. The pool halts, and only a reopen of both periods, the
/// latest first, repairs it.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn reopen_repairs_a_period_that_closed_without_an_entry() {
    let pool = connect_pool().await;
    for method in ["fifo", "lifo"] {
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        drop_feed_slot(&pool).await;
        let f = seed_fixture(&pool, method, "running_avg").await;
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
        create_period(&pool, 2, NEXT_START, NEXT_END).await;

        receipt_at(&pool, f.pool_id, 1, T10, 100, 10).await;
        let first = deplete_at(&pool, f.pool_id, 2, T12, 150).await;
        receipt_at(&pool, f.pool_id, 3, T13, 50, 10).await;
        mark_dirty(&pool, f.pool_id).await;
        drain_recalc(&pool).await;
        // Without a feed, nothing tells the engine about this late receipt.
        receipt_at(&pool, f.pool_id, 4, T09, 100, 4).await;
        assert_eq!(close_period(&pool, 1, "first", true).await["closed"], json!(true));
        let second = deplete_at(&pool, f.pool_id, 5, N09, 60).await;
        assert_eq!(close_period(&pool, 2, "first", true).await["closed"], json!(true));
        let book = aggregate(&pool, f.pool_id).await.unwrap().2;
        assert_eq!(inventory_balance(&pool).await, book, "the account follows the pool");
        let wrong = authoritative_of(&pool, first).await;
        assert_ne!(variance_balance(&pool).await, 0, "the first close did not know the receipt");

        sqlx::query("SELECT ledger_feed_reseed()").execute(&pool).await.unwrap();
        assert_eq!(recalc_step(&pool).await["escalated"]["closed_period_id"], json!(1));
        let message: String = sqlx::query_scalar("SELECT operator_message FROM recalc_escalations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            message.contains("ledger_reopen_period(") && message.contains("on or after 2026-07-11"),
            "{message}"
        );

        // The first period cannot reopen while the second is closed.
        let err = try_reopen(&pool, 1, Some("ops"), Some("late receipt")).await.unwrap_err();
        assert_eq!(sqlstate(&err), "55000");
        assert!(err.to_string().contains("PeriodReopen: accounting_period 1"), "{err}");
        assert!(err.to_string().contains("Reopen accounting_period 2 first"), "{err}");
        assert_eq!(count(&pool, "SELECT count(*) FROM accounting_period_reopening").await, 0);

        // The reopen of the second period does not free the pool yet.
        let report = try_reopen(&pool, 2, Some("ops"), Some("late receipt")).await.unwrap();
        assert_eq!(report["resumed_pools"], json!([]), "{report}");
        assert_eq!(
            report["halted"],
            json!([{"pool_id": f.pool_id, "closed_period_id": 1}]),
            "{report}"
        );
        assert_eq!(recalc_step(&pool).await["claimed"], json!(false), "the pool stays halted");

        let report = try_reopen(&pool, 1, Some("ops"), Some("late receipt")).await.unwrap();
        assert_eq!(report["reopened"], json!(true));
        assert_eq!(report["was_closed_by"], json!("first"));
        assert_eq!(report["resumed_pools"], json!([f.pool_id]), "{report}");
        assert_eq!(report["halted"], json!([]));
        assert_eq!(period_state(&pool, 1).await, ("open".to_string(), None));

        // The engine corrects both periods, each on the date of the issue.
        drain_recalc(&pool).await;
        assert_ne!(authoritative_of(&pool, first).await, wrong, "{method}");
        assert!(authoritative_of(&pool, second).await.is_some());
        assert_eq!(misdated_corrections(&pool).await, 0);

        for id in [1, 2] {
            let report = close_period(&pool, id, "second", false).await;
            assert_eq!(report["closed"], json!(true), "{report}");
        }
        let entries = average_entries(&pool, f.pool_id).await;
        assert_strict_settled(&pool, f.pool_id, method == "lifo", &entries, method).await;
        assert_eq!(variance_balance(&pool).await, 0, "the new close takes back the old residue");
        assert_eq!(count(&pool, "SELECT count(*) FROM recalc_escalations").await, 0);
        assert_eq!(count(&pool, "SELECT count(*) FROM accounting_period_reopening").await, 2);
    }
}

/// A forgotten document. The closed period refuses it, the reopened one takes it,
/// and the same period can close and reopen again.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_missing_document_enters_a_reopened_period() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let consumer = reset_feed(&pool).await;
    seed_method_pools(&pool, &["fifo", "lifo", "wac", "std"]).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    for p in 1..=4 {
        receipt_at(&pool, p, p, T10, 10, 100).await;
        deplete_at(&pool, p, 10 + p, T12, 5).await;
    }

    let submit_late = async |round: i64, p: i64| {
        sqlx::query_scalar::<_, i64>("SELECT ledger_submit_trx('po_receipt', $1, $2, $3)")
            .bind(100 * round + p)
            .bind(T09)
            .bind(json!([value_line(p, "po_receipt_line", 10, 331)]))
            .fetch_one(&pool)
            .await
    };
    for round in 1..=2 {
        assert_eq!(close_with_feed(&pool, &consumer, 1, true).await["closed"], json!(true));
        for p in 1..=4 {
            let err = submit_late(round, p).await.expect_err("the period is closed");
            assert_eq!(sqlstate(&err), "55000");
        }
        try_reopen(&pool, 1, Some("ops"), Some("forgotten")).await.unwrap();
        for p in 1..=4 {
            submit_late(round, p).await.expect("the period is open again");
        }
    }

    assert_eq!(close_with_feed(&pool, &consumer, 1, true).await["closed"], json!(true));
    for (p, lifo) in [(1, false), (2, true)] {
        let entries = average_entries(&pool, p).await;
        assert_strict_settled(&pool, p, lifo, &entries, "after the last close").await;
    }
    assert_average_settled(&pool, 3, "after the last close").await;
    assert_eq!(misdated_corrections(&pool).await, 0);
    drop_feed_slot(&pool).await;
}

/// The database itself refuses a reopen that has no record of this close, and the
/// function refuses a call without an actor or a reason.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_reopen_needs_a_record_of_this_close() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    create_period(&pool, 2, NEXT_START, NEXT_END).await;

    // Not closed: nothing happens, and nothing is recorded.
    let report = try_reopen(&pool, 1, Some("ops"), Some("why")).await.unwrap();
    assert_eq!((&report["reopened"], &report["state"]), (&json!(false), &json!("open")));
    assert!(try_reopen(&pool, 9, Some("ops"), Some("why")).await.is_err(), "unknown period");

    close_period(&pool, 1, "closer", true).await;
    for (actor, reason) in
        [(None, Some("why")), (Some("ops"), None), (Some(" "), Some("why")), (Some("ops"), Some(""))]
    {
        assert!(try_reopen(&pool, 1, actor, reason).await.is_err(), "{actor:?} {reason:?}");
    }
    let flip = "UPDATE accounting_period SET state = 'open', closed_at = NULL, closed_by = NULL \
                 WHERE id = 1";
    let err = sqlx::query(flip).execute(&pool).await.expect_err("no record");
    assert_eq!(sqlstate(&err), "55000");
    assert_eq!(period_state(&pool, 1).await, ("closed".to_string(), Some("closer".to_string())));
    assert_eq!(count(&pool, "SELECT count(*) FROM accounting_period_reopening").await, 0);

    try_reopen(&pool, 1, Some("ops"), Some("why")).await.unwrap();
    let record: (String, String, String, bool) = sqlx::query_as(
        "SELECT reopened_by, reason, closed_by, closed_at < reopened_at \
           FROM accounting_period_reopening WHERE period_id = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(record, ("ops".into(), "why".into(), "closer".into(), true));

    // The record of the first close does not open the second one.
    close_period(&pool, 1, "closer", true).await;
    let err = sqlx::query(flip).execute(&pool).await.expect_err("the record is used");
    assert_eq!(sqlstate(&err), "55000");

    // A record does not permit another change, and it stays.
    try_reopen(&pool, 1, Some("ops"), Some("again")).await.unwrap();
    for sql in [
        "UPDATE accounting_period_reopening SET reason = 'other'",
        "DELETE FROM accounting_period_reopening",
        "DELETE FROM accounting_period WHERE id = 1",
    ] {
        assert!(sqlx::query(sql).execute(&pool).await.is_err(), "{sql}");
    }

    // The trigger keeps the order also against a hand-written record.
    close_period(&pool, 1, "closer", true).await;
    close_period(&pool, 2, "closer", true).await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO accounting_period_reopening (period_id, reopened_by, reason, closed_at) \
         SELECT id, 'ops', 'why', closed_at FROM accounting_period WHERE id = 1",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let err = sqlx::query(flip).execute(&mut *tx).await.expect_err("period 2 is closed");
    assert!(err.to_string().contains("PeriodReopen:"), "{err}");
}

/// A close of the later period and a reopen of the earlier one never both
/// succeed, in either order.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_reopen_and_a_later_close_exclude_each_other() {
    const CLOSE: &str = "SELECT ledger_close_period(2, 'closer', true)";
    const REOPEN: &str = "SELECT ledger_reopen_period(1, 'ops', 'why')";
    let pool = connect_pool().await;
    for (first, second, error) in [
        (CLOSE, REOPEN, "Reopen accounting_period 2 first"),
        (REOPEN, CLOSE, "accounting_period 1 is still open"),
    ] {
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        let f = seed_fixture(&pool, "fifo", "running_avg").await;
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
        create_period(&pool, 2, NEXT_START, NEXT_END).await;
        receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
        close_period(&pool, 1, "closer", true).await;
        close_step(&pool, 2, "closer", true).await;

        let mut tx = pool.begin().await.unwrap();
        sqlx::query(first).execute(&mut *tx).await.unwrap();
        let other = connect_pool().await;
        let waiting = tokio::spawn(async move {
            sqlx::query_scalar::<_, Value>(second).fetch_one(&other).await
        });
        wait_until_blocked(&pool, second).await;
        tx.commit().await.unwrap();
        let err = waiting.await.unwrap().expect_err("the second call must fail");
        assert!(err.to_string().contains(error), "{err}");
    }
}

/// A pass that still sees the closed period halts its pool. The reopen waits for
/// the pass and then restarts the pool, so no halt stays behind.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_reopen_waits_for_a_pass_that_halts_a_pool() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T10, 100, 10).await;
    let issue = deplete_at(&pool, f.pool_id, 2, T11, 40).await;
    mark_dirty(&pool, f.pool_id).await;
    drain_recalc(&pool).await;
    receipt_at(&pool, f.pool_id, 3, T09, 100, 5).await;
    close_period(&pool, 1, "closer", true).await;
    sqlx::query("SELECT ledger_feed_reseed()").execute(&pool).await.unwrap();

    let mut pass = pool.begin().await.unwrap();
    let report: Value =
        sqlx::query_scalar("SELECT ledger_recalc_step()").fetch_one(&mut *pass).await.unwrap();
    assert_eq!(report["escalated"]["closed_period_id"], json!(1));
    let other = connect_pool().await;
    let reopen =
        tokio::spawn(async move { try_reopen(&other, 1, Some("ops"), Some("why")).await });
    wait_until_blocked(&pool, "SELECT ledger_reopen_period(").await;
    pass.commit().await.unwrap();

    let report = reopen.await.unwrap().unwrap();
    assert_eq!(report["resumed_pools"], json!([f.pool_id]), "{report}");
    drain_recalc(&pool).await;
    assert_eq!(authoritative_of(&pool, issue).await, Some(5));
}
