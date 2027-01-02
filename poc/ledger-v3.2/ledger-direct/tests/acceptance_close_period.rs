//! Acceptance tests for `ledger_close_period` / `ledger_settle_pool` — the
//! close-time finalize (design-v3.2 §7; recalc-e).
//!
//! Cases pin: the period-scoped recalc-drain gate (blocks with per-pool G2a/G2b
//! detail, passes once drained); forced close draining synchronously (never
//! skipping); the exact value of each drained pool, and the sweep of a value that
//! no entry explains; the refusal to close with negative
//! inventory, and a next-period shortage that stays open across the close;
//! stamp-only finalize + idempotent re-close; closer serialization; the 0017
//! immutability triggers (PeriodClosed, SQLSTATE 55000, for backdated events and
//! post-close settlement generations, next-period flow untouched); in-order
//! close enforcement; and the on-demand `ledger_settle_pool` drain.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use tokio::task::JoinHandle;

async fn try_submit_at(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    posted_at: &str,
    lines: Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar::<_, i64>("SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)")
        .bind(trx_type)
        .bind(source_id)
        .bind(posted_at)
        .bind(lines)
        .fetch_one(pool)
        .await
}

/// The gate blocks while the pool's in-period tail is unsettled, and the period
/// stays `closing`. It passes once continuous recalc drains the tail; the
/// pass-path close still sweeps.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn gate_blocks_then_passes_after_drain() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;

    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, f.pool_id, 2, T10, 10, 300).await;
    let d = deplete_at(&pool, f.pool_id, 3, T11, 15).await;

    let report = close_period(&pool, 1, "closer", false).await;
    assert_eq!(report["closed"], json!(false));
    assert_eq!(report["state"], json!("closing"));
    assert_eq!(report["gate"]["passed"], json!(false));
    assert_eq!(report["gate"]["lagging"][0]["pool_id"], json!(f.pool_id));
    assert_eq!(report["gate"]["lagging"][0]["unsettled_events"], json!(3));
    assert_eq!(period_state(&pool, 1).await, ("closing".to_string(), None));

    let d2 = deplete_at(&pool, f.pool_id, 4, N09, 1).await;

    mark_dirty(&pool, f.pool_id).await;
    drain_recalc(&pool).await;

    let report = close_period(&pool, 1, "closer", false).await;
    assert_eq!(report["closed"], json!(true));
    assert_eq!(report["gate"]["passed"], json!(true));
    assert_eq!(report["forced"], json!(false));
    assert_eq!(report["sweep"]["pools_swept"], json!(1));
    let (state, by) = period_state(&pool, 1).await;
    assert_eq!((state.as_str(), by.as_deref()), ("closed", Some("closer")));

    // Both depletions carry a finalized max-generation settlement, and the
    // aggregate is exactly the open-layer value.
    assert!(authoritative_of(&pool, d).await.is_some());
    assert!(authoritative_of(&pool, d2).await.is_some());
    let (_, _, value_sum) = aggregate(&pool, f.pool_id).await.unwrap();
    assert_eq!(value_sum, layer_value(&pool, f.pool_id).await);
}

/// Re-closing a closed period is an `already_closed` no-op: no new GL, no new
/// settlement generations, stamp untouched.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn reclose_is_a_noop() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    deplete_at(&pool, f.pool_id, 2, T10, 4).await;

    let first = close_period(&pool, 1, "closer", true).await;
    assert_eq!(first["closed"], json!(true));
    let gl_rows = count(&pool, "SELECT count(*) FROM posting_line").await;
    let settlements = count(&pool, "SELECT count(*) FROM cost_settlement").await;

    let again = close_period(&pool, 1, "someone-else", false).await;
    assert_eq!(again["already_closed"], json!(true));
    assert_eq!(again["closed"], json!(true));
    assert_eq!(count(&pool, "SELECT count(*) FROM posting_line").await, gl_rows);
    assert_eq!(count(&pool, "SELECT count(*) FROM cost_settlement").await, settlements);
    assert_eq!(period_state(&pool, 1).await.1.as_deref(), Some("closer"));
}

/// Concurrent close callers serialize on the closer mutex: exactly one does
/// the work, the other observes `already_closed`.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn concurrent_closers_serialize() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    deplete_at(&pool, f.pool_id, 2, T10, 4).await;

    let pool_a = connect_pool().await;
    let pool_b = connect_pool().await;
    let (a, b) = tokio::join!(
        close_period(&pool_a, 1, "a", true),
        close_period(&pool_b, 1, "b", true),
    );
    let noop_count = [&a, &b]
        .iter()
        .filter(|r| r["already_closed"] == json!(true))
        .count();
    assert_eq!(noop_count, 1, "exactly one caller no-ops: a={a}, b={b}");
    assert_eq!(a["closed"], json!(true));
    assert_eq!(b["closed"], json!(true));
    assert_eq!(period_state(&pool, 1).await.0, "closed");
}

/// Forced close never skips: it drains the lagging pools synchronously in the
/// close call and the report carries the G2b-sized move it paid.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn forced_close_drains_synchronously() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, f.pool_id, 2, T10, 5, 300).await;
    let d = deplete_at(&pool, f.pool_id, 3, T11, 12).await;

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true));
    assert_eq!(report["forced"], json!(true));
    assert_eq!(report["gate"]["passed"], json!(false));
    // G2b: 10×100 + 5×300 + 12×167 (observed running average) = 4504.
    assert_eq!(report["gate"]["unsettled_gross_total"], json!(4504));
    assert_eq!(report["drained"]["settlements_written"], json!(1));
    assert_eq!(report["drained"]["adjustments_posted"], json!(1));

    // Draws 10@100 + 2@300 → banker_div(1600, 12) = 133.
    assert_eq!(authoritative_of(&pool, d).await, Some(133));
    assert_eq!(period_state(&pool, 1).await.0, "closed");
}

/// A book value that no entry explains goes to variance on a zero-qty
/// cost_adjustment_line, and the aggregate ends at the value of the layers. Here
/// the test itself adds 4 to the book.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn sweep_posts_an_unexplained_value() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, f.pool_id, 2, T10, 5, 300).await;
    deplete_at(&pool, f.pool_id, 3, T11, 12).await;
    sqlx::query("UPDATE pool_state SET value_sum = value_sum + 4").execute(&pool).await.unwrap();

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["sweep"]["residues"][0]["residue"], json!(4));
    assert_eq!(report["sweep"]["residue_abs_total"], json!(4));

    let (qty, unit_cost, value_sum) = aggregate(&pool, f.pool_id).await.unwrap();
    assert_eq!((qty, unit_cost, value_sum), (3, 300, 900));
    assert_eq!(value_sum, layer_value(&pool, f.pool_id).await);

    // Positive residue: book overstated → debit variance, credit inventory,
    // riding a zero-qty adjustment line.
    let (amount, debit, credit, qty) = sqlx::query_as::<_, (i64, i64, i64, i64)>(
        "SELECT pl.amount, pl.debit_account, pl.credit_account, tl.qty \
           FROM posting_line pl JOIN trx_line tl ON tl.id = pl.trx_line_id \
          WHERE pl.id = $1",
    )
    .bind(report["sweep"]["residues"][0]["posting_line_id"].as_i64().unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((amount, debit, credit, qty), (4, VAR_ACCT, INV_ACCT, 0));

    // The close runs long after the period, and its journal rows stay inside it:
    // the correction on the day of the issue, the residue at the period end.
    assert_eq!(misdated_corrections(&pool).await, 0);
    let dates = sqlx::query_as::<_, (i64, String)>(
        "SELECT tl.qty, (pl.posted_at AT TIME ZONE 'UTC')::text FROM posting_line pl \
           JOIN trx_line tl ON tl.id = pl.trx_line_id \
          WHERE pl.event_type = 'cost_adjustment' ORDER BY pl.id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        dates,
        vec![(-12, "2026-07-11 11:00:00".into()), (0, "2026-07-11 23:59:59.999999".into())]
    );
}

/// The close of a period drains its pools to the head of the stream. The
/// correction of a next-period issue still lands in the next period.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_dates_next_period_corrections_in_the_next_period() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, f.pool_id, 2, T10, 10, 300).await;
    deplete_at(&pool, f.pool_id, 3, T11, 5).await;
    deplete_at(&pool, f.pool_id, 4, N09, 5).await;

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true));
    let by_day = sqlx::query_as::<_, (String, i64)>(
        "SELECT (pl.posted_at AT TIME ZONE 'UTC')::date::text, count(*) FROM posting_line pl \
          WHERE pl.event_type = 'cost_adjustment' GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(by_day, vec![("2026-07-11".into(), 1), ("2026-07-12".into(), 1)]);
    assert_eq!(misdated_corrections(&pool).await, 0);
}

/// Rounded estimates leave a value in an empty pool, and the corrections take
/// exactly that value out. The close has nothing to sweep.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_leaves_no_residue() {
    for method in ["fifo", "lifo"] {
        let pool = connect_pool().await;
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        let f = seed_fixture(&pool, method, "running_avg").await;
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;

        // 2000 received, 5 issued at the average 133, 1000 received, 12 issued at
        // the average 195: 3000 - 665 - 2340 = -5.
        receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
        receipt_at(&pool, f.pool_id, 2, T10, 5, 200).await;
        deplete_at(&pool, f.pool_id, 3, T11, 5).await;
        receipt_at(&pool, f.pool_id, 4, T12, 2, 500).await;
        deplete_at(&pool, f.pool_id, 5, T13, 12).await;
        assert_eq!(aggregate(&pool, f.pool_id).await, Some((0, 195, -5)));

        let report = close_period(&pool, 1, "closer", true).await;
        assert_eq!(report["closed"], json!(true));
        assert_eq!(report["sweep"]["residue_abs_total"], json!(0));
        let entries = average_entries(&pool, f.pool_id).await;
        assert_strict_settled(&pool, f.pool_id, method == "lifo", &entries, "closed").await;
        let (qty, _, value_sum) = aggregate(&pool, f.pool_id).await.unwrap();
        assert_eq!((qty, value_sum), (0, 0));
    }
}

/// A period cannot close while a pool is negative at its end, forced or not.
/// The report names the pool. An in-period receipt fills the shortage, and the
/// closed issue then carries the receipt's cost with no residue.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn negative_inventory_blocks_the_close_until_a_receipt_fills_it() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 5, 100).await;
    let d = deplete_at(&pool, f.pool_id, 2, T10, 8).await;
    // On hand is positive again, but only from the next period.
    receipt_at(&pool, f.pool_id, 3, N09, 50, 900).await;

    for force in [false, true] {
        let report = close_period(&pool, 1, "closer", force).await;
        assert_eq!(report["closed"], json!(false), "{report}");
        assert_eq!(report["state"], json!("open"), "a receipt must be possible");
        assert_eq!(report["forced"], json!(false));
        assert_eq!(report["gate"]["negative"], json!([{"pool_id": f.pool_id, "qty": -3}]));
    }

    receipt_at(&pool, f.pool_id, 4, T11, 3, 260).await;
    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
    assert_eq!(report["sweep"]["residue_abs_total"], json!(0));
    // (5×100 + 3×260) / 8 = 160.
    assert_eq!(authoritative_of(&pool, d).await, Some(160));
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((50, 900, 45_000)));
}

/// The rule covers WAC too: next-period stock does not hide a pool that is negative
/// at the period end.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn negative_inventory_of_a_strict_method_blocks_the_close() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, N09, 10, 100).await;
    deplete_at(&pool, f.pool_id, 2, T10, 4).await;

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(false), "{report}");
    assert_eq!(report["gate"]["negative"], json!([{"pool_id": f.pool_id, "qty": -4}]));

    receipt_at(&pool, f.pool_id, 3, T09, 4, 100).await;
    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
}

/// The close recalculates average cost: a late receipt with an earlier date
/// changes the issue, the correction stays in the period, and no value goes to
/// the variance account. A next-period receipt changes nothing.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_recalculates_average_cost() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    sqlx::query("UPDATE posting_account_map SET variance_acct = NULL").execute(&pool).await.unwrap();
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T10, 10, 100).await;
    let issue = deplete_at(&pool, f.pool_id, 2, T12, 5).await;
    receipt_at(&pool, f.pool_id, 3, T09, 10, 200).await;
    receipt_at(&pool, f.pool_id, 4, N09, 10, 900).await;

    let report = close_period(&pool, 1, "closer", false).await;
    assert_eq!(report["closed"], json!(false), "unsettled average cost blocks: {report}");
    assert_eq!(report["gate"]["lagging"][0]["pool_id"], json!(f.pool_id));

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
    assert_eq!(report["sweep"]["residue_abs_total"], json!(0));
    let corrections = sqlx::query_as::<_, (i64, i64, i64, i64, String)>(
        "SELECT tl.source_trx_line_id, pl.amount, pl.debit_account, pl.credit_account, \
                (pl.posted_at AT TIME ZONE 'UTC')::date::text \
           FROM posting_line pl JOIN trx_line tl ON tl.id = pl.trx_line_id \
          WHERE pl.event_type = 'cost_adjustment'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(corrections, vec![(issue, 250, ADJ_ACCT, INV_ACCT, "2026-07-11".into())]);
    assert_average_settled(&pool, f.pool_id, "closed").await;
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((25, 450, 11_250)));
}

/// A close never freezes an average cost pool whose book value differs from the
/// recalculated stock.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_refuses_an_average_cost_mismatch() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T10, 10, 100).await;
    sqlx::query("UPDATE pool_state SET value_sum = value_sum + 1").execute(&pool).await.unwrap();

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["step"], json!("close"), "{report}");
    let err = report["error"].as_str().unwrap();
    assert!(
        err.contains("AverageMismatch: pool 1 differs from its recalculated stock by \
                                  quantity 0 and value 1"),
        "{err}"
    );
    assert_eq!(period_state(&pool, 1).await, ("open".to_string(), None));
}

/// Start the closing call of period 1, and wait until its sweep blocks on a row that
/// the test holds.
async fn close_until_blocked(pool: &PgPool) -> JoinHandle<Result<Value, sqlx::Error>> {
    let closer_pool = connect_pool().await;
    let closer = tokio::spawn(async move {
        sqlx::query_scalar("SELECT ledger_close_period(1, 'closer', true)")
            .fetch_one(&closer_pool)
            .await
    });
    wait_until_blocked(pool, "ledger_close_period(1").await;
    closer
}

/// Hold the aggregate row of a pool until the transaction ends.
async fn hold_aggregate(pool: &PgPool, pool_id: i64) -> Transaction<'static, Postgres> {
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pool_state WHERE pool_id = $1 AND layer_id = 0 FOR UPDATE")
        .bind(pool_id)
        .execute(&mut *held)
        .await
        .unwrap();
    held
}

/// Add a line to the last trx, past the test of the pending close.
async fn insert_line(
    db: impl sqlx::PgExecutor<'_>,
    pool_id: i64,
    line_type: &str,
    qty: i64,
) {
    sqlx::query(
        "INSERT INTO trx_line (trx_id, pool_id, line_type, qty, unit_cost, value_amount, posted_at) \
         SELECT max(id), $1, $2::line_type, $3, 100, CASE WHEN $3 > 0 THEN $3 * 100 END, \
                $4::timestamptz FROM trx",
    )
    .bind(pool_id)
    .bind(line_type)
    .bind(qty)
    .bind(T10)
    .execute(db)
    .await
    .unwrap();
}

/// A line that commits while the close sweeps, past the test of the pending close,
/// is caught under the fence. The gate saw no negative pool, and the event count
/// covers recalculated pools only.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn strict_method_issue_during_the_sweep_aborts_the_close() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let fifo = seed_fixture(&pool, "fifo", "running_avg").await;
    let std = seed_pool(&pool, 2, 2, 2, "std", "running_avg").await;
    set_standard_cost(&pool, &std, 100).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, fifo.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, std.pool_id, 2, N09, 10, 100).await;
    close_step(&pool, 1, "closer", true).await;

    let held = hold_aggregate(&pool, fifo.pool_id).await;
    let closer = close_until_blocked(&pool).await;
    insert_line(&pool, std.pool_id, "inv_adjustment_line", -4).await;
    held.rollback().await.unwrap();

    let report = closer.await.unwrap().expect("the close must stop");
    assert_eq!(report["closed"], json!(false));
    let err = report["error"].as_str().unwrap();
    assert!(err.contains("NegativeInventory: pool 2 has quantity -4"), "{err}");
    assert_eq!(period_state(&pool, 1).await, ("open".to_string(), None));
}

/// A line that comes into the period after the gate is not delivered by the feed
/// yet. The count under the fence finds it, in a pool that the sweep still costs and
/// in a pool that the gate did not see. The fence waits for a line that is not
/// committed. The close writes nothing.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_event_during_the_sweep_aborts_the_close() {
    for (late_pool, commits_late) in [(2, false), (3, false), (3, true)] {
        let pool = connect_pool().await;
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        for id in [1, 2, 3] {
            seed_pool(&pool, id, id, id, "fifo", "running_avg").await;
        }
        create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
        receipt_at(&pool, 1, 1, T09, 10, 100).await;
        receipt_at(&pool, 2, 2, T09, 10, 100).await;
        close_step(&pool, 1, "closer", true).await;

        let held = hold_aggregate(&pool, 1).await;
        let closer = close_until_blocked(&pool).await;
        let mut late = pool.begin().await.unwrap();
        insert_line(&mut *late, late_pool, "po_receipt_line", 5).await;
        if commits_late {
            held.rollback().await.unwrap();
            let at_the_fence = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' \
                                   AND classid = 32022 AND objid = 0 AND NOT granted";
            while count(&pool, at_the_fence).await == 0 {
                assert!(!closer.is_finished(), "the close must wait at the fence");
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            late.commit().await.unwrap();
        } else {
            late.commit().await.unwrap();
            held.rollback().await.unwrap();
        }

        let report = closer.await.unwrap().expect("the close must stop");
        assert_eq!(report["closed"], json!(false));
        let err = report["error"].as_str().unwrap();
        assert!(err.contains("1 physical event(s) landed in period 1"), "pool {late_pool}: {err}");
        assert_eq!(period_state(&pool, 1).await, ("open".to_string(), None));
        let layers = "SELECT count(*) FROM pool_state WHERE layer_id > 0";
        assert_eq!(count(&pool, layers).await, 0, "the sweep is undone");
    }
}

/// An entry of the next period with two pools holds the fence from its first line,
/// and waits for a pool that the close holds. Postgres aborts one of the two, and
/// the other one finishes. A repeat of the aborted call then works.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn an_entry_with_two_pools_and_a_close_do_not_hang() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    for id in [1, 2] {
        seed_pool(&pool, id, id, id, "fifo", "running_avg").await;
    }
    let std = seed_pool(&pool, 3, 3, 3, "std", "running_avg").await;
    set_standard_cost(&pool, &std, 100).await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, 1, 1, T09, 10, 100).await;
    receipt_at(&pool, 2, 2, T09, 10, 100).await;
    close_step(&pool, 1, "closer", true).await;

    // The close holds pool 1 and waits for pool 2. The entry posts to pool 3 first.
    let held = hold_aggregate(&pool, 2).await;
    let closer = close_until_blocked(&pool).await;
    let entry = || {
        let lines = json!([
            line(3, "po_receipt_line", 1, 100),
            line(1, "po_receipt_line", 1, 100),
        ]);
        let pool = pool.clone();
        async move { try_submit_at(&pool, "po_receipt", 3, N09, lines).await }
    };
    let submitter = tokio::spawn(entry());
    wait_until_blocked(&pool, "ledger_submit_trx").await;
    held.rollback().await.unwrap();

    let (closed, posted) = (closer.await.unwrap(), submitter.await.unwrap());
    match (&closed, &posted) {
        (Err(e), Ok(_)) => assert_eq!(sqlstate(e), "40P01", "{e}"),
        (Ok(report), Err(e)) => {
            assert_eq!(sqlstate(e), "40P01", "{e}");
            assert_eq!(report["closed"], json!(true), "{report}");
        }
        _ => panic!("one of the two must stop: {closed:?}, {posted:?}"),
    }
    entry().await.expect("the entry, or its repeat");
    close_step(&pool, 1, "closer", true).await;
    assert_eq!(period_state(&pool, 1).await.0, "closed");
    assert_eq!(aggregate(&pool, 1).await, Some((11, 100, 1100)));
}

/// A shortage that a next-period issue opens does not block the close. It is
/// not swept into variance, and the receipt that fills it later re-costs only
/// the open-period issue: the pool does not halt and the closed cost stands.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn next_period_shortage_survives_the_close_and_fills_later() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "lifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 9, 100).await;
    let closed = deplete_at(&pool, f.pool_id, 2, T10, 4).await;
    let open = deplete_at(&pool, f.pool_id, 3, N09, 8).await;

    let report = close_period(&pool, 1, "closer", true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
    assert_eq!(report["sweep"]["residue_abs_total"], json!(0), "a shortage is not a residue");
    // 5@100 + 3 short at the observed 100.
    assert_eq!(open_shortage(&pool, f.pool_id).await, (3, 300));
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((-3, 100, -300)));

    receipt_at(&pool, f.pool_id, 4, N10, 3, 180).await;
    let settled = settle_pool(&pool, f.pool_id).await;
    assert_eq!(settled["settled"], json!(true), "{settled}");
    // (5×100 + 3×180) / 8 = 130.
    assert_eq!(authoritative_of(&pool, open).await, Some(130));
    assert_eq!(authoritative_of(&pool, closed).await, Some(100));
    let (qty, _, value_sum) = aggregate(&pool, f.pool_id).await.unwrap();
    assert_eq!((qty, value_sum), (0, 0));
    assert_eq!(count(&pool, "SELECT count(*) FROM recalc_escalation").await, 0);
}

/// A passing unforced close still drains an unsettled next-period tail before
/// sweeping: the residue is only defined at full settlement.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn unforced_close_drains_next_period_tail_for_the_sweep() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    deplete_at(&pool, f.pool_id, 2, T10, 4).await;
    mark_dirty(&pool, f.pool_id).await;
    drain_recalc(&pool).await;

    // In-period settled; next-period activity unsettled at close time.
    receipt_at(&pool, f.pool_id, 3, N09, 5, 300).await;
    let d_next = deplete_at(&pool, f.pool_id, 4, N10, 7).await;

    let report = close_period(&pool, 1, "closer", false).await;
    assert_eq!(report["closed"], json!(true));
    assert_eq!(report["gate"]["passed"], json!(true));

    let (_, _, value_sum) = aggregate(&pool, f.pool_id).await.unwrap();
    assert_eq!(value_sum, layer_value(&pool, f.pool_id).await);
    // The tail was drained on the way: the next-period depletion is settled.
    assert!(authoritative_of(&pool, d_next).await.is_some());
}

/// The 0017 schema invariant: after close, a backdated physical event and a
/// new settlement generation for an in-period depletion both reject with
/// PeriodClosed (SQLSTATE 55000); next-period activity on the same pool is
/// untouched.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn immutability_rejects_backdate_and_new_generation() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    let d = deplete_at(&pool, f.pool_id, 2, T10, 4).await;
    assert_eq!(close_period(&pool, 1, "closer", true).await["closed"], json!(true));

    let backdate = try_submit_at(
        &pool,
        "inv_adjustment",
        90,
        T12,
        json!([line(f.pool_id, "inv_adjustment_line", 1, 50)]),
    )
    .await;
    assert_eq!(sqlstate(&backdate.unwrap_err()), "55000");

    let new_generation = sqlx::query(
        "INSERT INTO cost_settlement \
                (depletion_trx_line_id, recalc_generation, authoritative_unit_cost, \
                 prior_unit_cost, adjustment_posting_line_id, authoritative_value, prior_value) \
         VALUES ($1, 99, 1, 1, NULL, 1, 1)",
    )
    .bind(d)
    .execute(&pool)
    .await;
    assert_eq!(sqlstate(&new_generation.unwrap_err()), "55000");

    // The same pool keeps flowing in the next period.
    receipt_at(&pool, f.pool_id, 91, N09, 3, 200).await;
    let report = settle_pool(&pool, f.pool_id).await;
    assert_eq!(report["settled"], json!(true));
}

/// Guard rails: an empty period closes trivially; a missing period is
/// undefined_object; periods close in start_date order.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_guard_rails() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, "2026-06-01", "2026-06-30").await;
    create_period(&pool, 2, PERIOD_START, PERIOD_END).await;

    let out_of_order = sqlx::query_scalar::<_, Value>("SELECT ledger_close_period(2, 'x', false)")
        .fetch_one(&pool)
        .await;
    assert_eq!(sqlstate(&out_of_order.unwrap_err()), "55000");

    let missing = sqlx::query_scalar::<_, Value>("SELECT ledger_close_period(99, 'x', false)")
        .fetch_one(&pool)
        .await;
    assert_eq!(sqlstate(&missing.unwrap_err()), "42704");

    // No activity at all: both close trivially, in order.
    let june = close_period(&pool, 1, "closer", false).await;
    assert_eq!(june["closed"], json!(true));
    assert_eq!(june["gate"]["pools_in_scope"], json!(0));
    assert_eq!(close_period(&pool, 2, "closer", false).await["closed"], json!(true));
}

/// `ledger_settle_pool` drains one pool to head on demand, no-ops on
/// non-strict pools, and rejects unknown pools.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn settle_pool_drains_on_demand() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let fifo = seed_pool(&pool, 1, 1, 1, "fifo", "running_avg").await;
    let std = seed_pool(&pool, 2, 2, 2, "std", "running_avg").await;
    set_standard_cost(&pool, &std, 100).await;

    receipt_at(&pool, fifo.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, fifo.pool_id, 2, T10, 10, 300).await;
    let d = deplete_at(&pool, fifo.pool_id, 3, T11, 15).await;
    receipt_at(&pool, std.pool_id, 4, T09, 5, 100).await;

    let report = settle_pool(&pool, fifo.pool_id).await;
    assert_eq!(report["settled"], json!(true));
    assert_eq!(report["settlements_written"], json!(1));
    assert_eq!(report["adjustments_posted"], json!(1));
    assert_eq!(authoritative_of(&pool, d).await, Some(167));
    assert_eq!(count(&pool, "SELECT count(*) FROM recalc_queue").await, 0);

    let skipped = settle_pool(&pool, std.pool_id).await;
    assert_eq!(skipped["skipped"], json!("non_strict_method"));

    let unknown = sqlx::query_scalar::<_, Value>("SELECT ledger_settle_pool(999)")
        .fetch_one(&pool)
        .await;
    assert_eq!(sqlstate(&unknown.unwrap_err()), "42704");
}

/// The sweep fails loud (MissingVarianceAccount, whole close aborted) when a
/// pool needs a residue posting but its variance_acct is NULL; the period
/// stays open and a corrected map lets the close succeed.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn sweep_missing_variance_account_fails_loud() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Feedless fixture: no slot is ever created here, so waive the
    // close gate's feed-currency leg explicitly (0020).
    set_feed_required(&pool, false).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    sqlx::query("UPDATE posting_account_map SET variance_acct = NULL WHERE sku_id = $1")
        .bind(f.sku_id)
        .execute(&pool)
        .await
        .unwrap();
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    receipt_at(&pool, f.pool_id, 2, T10, 5, 300).await;
    deplete_at(&pool, f.pool_id, 3, T11, 12).await;
    sqlx::query("UPDATE pool_state SET value_sum = value_sum + 4").execute(&pool).await.unwrap();

    let report = close_period(&pool, 1, "x", true).await;
    assert!(report["error"].as_str().unwrap().contains("variance"), "{report}");
    assert_eq!(period_state(&pool, 1).await.0, "open");
    // The aborted close left no partial writes.
    assert_eq!(count(&pool, "SELECT count(*) FROM cost_settlement").await, 0);

    sqlx::query("UPDATE posting_account_map SET variance_acct = $2 WHERE sku_id = $1")
        .bind(f.sku_id)
        .bind(VAR_ACCT)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(close_period(&pool, 1, "closer", true).await["closed"], json!(true));
}

/// **acct-1vur.1** — the feed-currency gate leg (0020), pinned on the wedge
/// shape it exists to stop.
///
/// An event backdated BELOW the settled frontier and committed but not yet
/// delivered contributes to neither drain-gate signal: the lag LATERAL counts
/// only events above the frontier, and recost floors are written solely by the
/// feed. Before 0020 the close passed its gate, stamped an immutably wrong
/// valuation, misbooked the straggler's whole value as sweep residue, and
/// wedged the pool permanently once the late delivery dropped a floor below
/// the closed boundary (every later engine pass rejected by 0017). Now the
/// currency leg fails the close loudly — and force does not bypass it. After
/// the feed catches up the same close runs clean, at the CORRECT valuation.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn undelivered_backdate_fails_the_gate_then_closes_clean() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let consumer = reset_feed(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;

    // In-period activity, delivered and settled to the stream head. FIFO draws
    // the T11 lot, so the depletion's authoritative cost is 10.
    receipt_at(&pool, f.pool_id, 1, T11, 100, 10).await;
    receipt_at(&pool, f.pool_id, 2, T12, 100, 20).await;
    let d = deplete_at(&pool, f.pool_id, 3, T13, 50).await;
    ingest_all(&consumer).await;
    drain_recalc(&pool).await;
    assert_eq!(authoritative_of(&pool, d).await, Some(10));
    let (_, settled_through, floor) = settlement_of(&pool, f.pool_id).await.unwrap();
    assert_eq!(settled_through, Some(d), "frontier at the depletion");
    assert!(!floor, "no recost floor before the straggler");
    let settled_value = layer_value(&pool, f.pool_id).await;

    // The straggler: a cheaper lot business-dated BELOW the settled frontier,
    // committed but deliberately NOT ingested. It re-prices the settled T13
    // depletion (FIFO would draw it first at 5, not the T11 lot at 10).
    let rb = receipt_at(&pool, f.pool_id, 4, T10, 100, 5).await;

    // Neither drain-gate signal sees it — this is the blind spot the currency
    // leg covers, so pin that it really is invisible to them.
    assert_eq!(
        count(&pool, "SELECT count(*) FROM recalc_queue").await,
        0,
        "no delivery ⇒ pool not marked dirty"
    );
    assert!(!settlement_of(&pool, f.pool_id).await.unwrap().2, "no delivery ⇒ no recost floor");
    // The hot path DID move the aggregate; the layers are untouched. Left
    // unenforced, the sweep would write this 500 off to variance.
    assert_eq!(aggregate(&pool, f.pool_id).await.unwrap().2, settled_value + 500);
    assert_eq!(layer_value(&pool, f.pool_id).await, settled_value);

    // THE GATE: the close fails loud instead of stamping over the straggler.
    let report = close_period(&pool, 1, "closer", false).await;
    assert_eq!(report["closed"], json!(false));
    assert_eq!(report["gate"]["passed"], json!(false));
    assert_eq!(report["gate"]["feed"]["current"], json!(false));
    assert!(
        report["gate"]["feed"]["reason"].as_str().unwrap().starts_with("slot_behind_by_"),
        "names the currency failure: {report}"
    );
    assert_eq!(report["gate"]["lagging"], json!([]), "the drain gate alone would have passed");
    assert_eq!(period_state(&pool, 1).await.0, "closing");

    // FORCE DOES NOT BYPASS IT: the missing input is exactly what force
    // promises to fold in, and forcing past it misbooks the straggler's value.
    let forced = close_period(&pool, 1, "closer", true).await;
    assert_eq!(forced["closed"], json!(false), "force never bypasses the currency leg");
    assert_eq!(forced["gate"]["feed"]["current"], json!(false));
    assert_eq!(period_state(&pool, 1).await.0, "closing");
    // Nothing was swept: no variance misbooking, aggregate untouched.
    assert_eq!(
        count(&pool, "SELECT count(*) FROM posting_line WHERE event_type = 'cost_adjustment'").await,
        1
    );
    assert_eq!(aggregate(&pool, f.pool_id).await.unwrap().2, settled_value + 500);

    // The feed catches up: floor drops, the engine re-costs at the TRUE cost
    // while the period is still open, and the close then runs clean.
    let late = consumer.ingest_once(10_000).await.expect("feed ingest");
    assert_eq!(late.floors_lowered, 1);
    drain_recalc(&pool).await;
    assert_eq!(authoritative_of(&pool, d).await, Some(5), "re-costed against the backdated lot");
    ingest_until_current(&pool, &consumer).await;

    let ok = close_period(&pool, 1, "closer", false).await;
    assert_eq!(ok["closed"], json!(true), "clean close once the feed is current: {ok}");
    assert_eq!(ok["gate"]["passed"], json!(true));
    assert_eq!(ok["gate"]["feed"]["current"], json!(true));
    assert_eq!(period_state(&pool, 1).await.0, "closed");

    // The straggler is a real costed layer, not variance residue, and the
    // aggregate matches the authoritative layer value exactly.
    let straggler_layer = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pool_state WHERE pool_id = $1 AND layer_id = $2",
    )
    .bind(f.pool_id)
    .bind(rb)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(straggler_layer, 1, "the straggler became a costed layer");
    assert_eq!(aggregate(&pool, f.pool_id).await.unwrap().2, layer_value(&pool, f.pool_id).await);

    // No wedge: the engine is at rest, no floor, nothing queued.
    assert!(!settlement_of(&pool, f.pool_id).await.unwrap().2);
    assert_eq!(count(&pool, "SELECT count(*) FROM recalc_queue").await, 0);

    drop_feed_slot(&pool).await;
}

/// A missing slot is a hard gate failure under the default strict policy: with
/// `max_slot_wal_keep_size` permitting invalidation, an absent slot means
/// events may have been lost entirely, which is the silent-mis-valuation case
/// the whole leg exists to prevent. Force does not bypass it either.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_without_a_feed_slot_fails_loud() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    // Establish the premise directly rather than inheriting it from whichever
    // test ran last: reset_state does not touch replication slots.
    drop_feed_slot(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, f.pool_id, 1, T09, 10, 100).await;
    deplete_at(&pool, f.pool_id, 2, T10, 4).await;

    // No slot exists (reset_state left feed_required at its TRUE default).
    assert_eq!(
        count(&pool, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'ledger_feed'")
            .await,
        0
    );
    for force in [false, true] {
        let report = close_period(&pool, 1, "closer", force).await;
        assert_eq!(report["closed"], json!(false), "force={force}");
        assert_eq!(report["gate"]["feed"]["reason"], json!("slot_absent"), "force={force}");
        assert!(report["feed_lag_bytes"].is_null(), "no slot ⇒ no G1 reading");
        assert_eq!(period_state(&pool, 1).await.0, "closing");
    }

    // The documented waiver re-opens the feedless path.
    set_feed_required(&pool, false).await;
    let ok = close_period(&pool, 1, "closer", true).await;
    assert_eq!(ok["closed"], json!(true));
    assert_eq!(ok["gate"]["feed"]["current"], json!(true));

    // Leave the database strict: feed_required is persistent state, and a
    // waiver left behind here would silently disarm the gate for every later
    // user of poc_v3_2.
    set_feed_required(&pool, true).await;
}
