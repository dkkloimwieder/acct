//! Property test for `ledger_close_period` / `ledger_settle_pool`
//! (acct-1cer convention) — the close-time finalize net.
//!
//! Each case drives the REAL loop — `ledger_submit_trx` → logical slot →
//! dirty-set → `ledger_recalc_step` — over a random pool population (fifo /
//! lifo / wac / std) and a TWO-day business grid whose first day is covered by the
//! accounting period and whose second day is not, so every case randomizes
//! which events are in-period, which form an unsettled next-period tail at
//! close time, and how much drain the close itself must pay. Ingests, steps,
//! and crash-steps interleave randomly; the close is attempted unforced first
//! (gate-report sanity) and then forced — closing amid arbitrary unsettled
//! state is the point. Post-close it checks:
//!
//!   C1  completeness — every fifo/lifo depletion at or before the period end
//!       has a finalized max-generation settlement (the sweep drains swept
//!       pools to head, so ALL their depletions are settled)
//!   C2  oracle equivalence survives the close — an independent in-test layer
//!       walk (only banker_div shared) matches every settled depletion's
//!       max-generation authoritative cost on swept pools
//!   C3  exact values — per swept pool, aggregate value_sum == Σ open-layer
//!       value less the open next-period shortage, and the sweep finds nothing
//!   C4  immutability — random backdate attempts into the closed period all
//!       reject with PeriodClosed (SQLSTATE 55000), for every pool method
//!   C5  re-close is a no-op — no new GL, no new settlement generations
//!   C6  the pool keeps living — next-period activity flows, settles on
//!       demand via ledger_settle_pool, and its authoritative costs still
//!       match the reference walk over the full stream (prefix stability
//!       across the closed boundary, also when a receipt fills a shortage)
//!   C7  method isolation — std pools gain no settlement state and are never
//!       swept
//!   C8  no negative close — while any pool of any method is below zero at
//!       the period end, even a forced close refuses and names exactly those
//!       pools. In-period receipts for the missing quantity let it close.
//!   C9  journal dates — every correction has the date of its issue, and every
//!       swept residue has the last day of the closed period
//!   C10 average cost — every wac pool in scope closes at the cost of an
//!       independent moving average in date order, with no residue
//!   C11 reopen — after next-period activity, the period reopens, takes random
//!       late entries of every method, and closes again with C1 to C10 intact
//!   C12 calendar — after any sequence of new periods, closes and reopens, every
//!       period that is not closed starts after the frontier, and the earliest of
//!       them can close
//!   C13 queue — every entry that waited in ledger_inbox for the period is posted or
//!       dismissed when the period closes, and the next period's entries stay
//!   C14 saved stock — an item at two locations, with transfers, over four periods.
//!       After any sequence of entries, closes, reopens and reseeds, the costs and
//!       the stock that a pass saves at the closed frontier equal an independent
//!       calculation from the first entry

mod common;

use common::*;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::{json, Value};
use sqlx::PgPool;

/// Day one (in-period) + day two (next period, past PERIOD_END).
const TS_GRID: [&str; 8] = [T09, T10, T11, T12, T13, T14, N09, N10];
const METHODS: [&str; 4] = ["fifo", "lifo", "wac", "std"];
const AVERAGE_RANGES: [&str; 5] = ["moving", "1", "3", "7", "period"];

#[derive(Clone, Debug)]
enum Op {
    Receipt { pool_idx: usize, ts_idx: usize, qty: i64, value: i64 },
    Deplete { pool_idx: usize, ts_idx: usize, qty: i64 },
    /// Put a receipt (a positive quantity) or a depletion into ledger_inbox. Pool 9
    /// does not exist, so its entry fails.
    Queue { pool: i64, ts_idx: usize, qty: i64, value: i64 },
    Drain { limit: i32 },
    Ingest,
    Step,
    CrashStep,
}

fn op_strategy(n_pools: usize) -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..n_pools, 0..TS_GRID.len(), 1i64..=40, 0i64..=9_000)
            .prop_map(|(p, t, qty, value)| Op::Receipt { pool_idx: p, ts_idx: t, qty, value }),
        3 => (0..n_pools, 0..TS_GRID.len(), 1i64..=50)
            .prop_map(|(p, t, qty)| Op::Deplete { pool_idx: p, ts_idx: t, qty }),
        3 => (0..n_pools, 0..TS_GRID.len(), prop_oneof![-50i64..=-1, 1i64..=40], 0i64..=9_000, 0..12u32)
            .prop_map(|(p, ts_idx, qty, value, bad)| Op::Queue {
                pool: if bad == 0 { 9 } else { p as i64 + 1 },
                ts_idx,
                qty,
                value,
            }),
        1 => (1i32..4).prop_map(|limit| Op::Drain { limit }),
        2 => Just(Op::Ingest),
        2 => Just(Op::Step),
        1 => Just(Op::CrashStep),
    ]
}

/// (pools, ops, backdate probes (pool_idx, ts_idx ≤ day one), post-close pool,
/// late entries (pool_idx, ts_idx on day one, signed qty, receipt value))
#[allow(clippy::type_complexity)]
fn case_strategy() -> impl Strategy<
    Value = (
        usize,
        &'static str,
        Vec<Op>,
        Vec<(usize, usize)>,
        usize,
        Vec<(usize, usize, i64, i64)>,
    ),
> {
    (1usize..=METHODS.len()).prop_flat_map(|n_pools| {
        (
            Just(n_pools),
            proptest::sample::select(&AVERAGE_RANGES[..]),
            proptest::collection::vec(op_strategy(n_pools), 4..=14),
            proptest::collection::vec((0..n_pools, 0..6usize), 1..=3),
            0..n_pools,
            proptest::collection::vec(
                (0..n_pools, 0..6usize, prop_oneof![-20i64..=-1, 1i64..=30], 0i64..=9_000),
                0..=4,
            ),
        )
    })
}

/// Signed swept residue for a pool: zero-qty cost_adjustment_lines, positive
/// when the sweep moved value out of inventory into variance.
async fn swept_residue(pool: &PgPool, pid: i64) -> i128 {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT pl.amount, pl.debit_account FROM posting_line pl \
           JOIN trx_line tl ON tl.id = pl.trx_line_id \
          WHERE tl.pool_id = $1 AND tl.line_type = 'cost_adjustment_line' AND tl.qty = 0",
    )
    .bind(pid)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.iter()
        .map(|&(amount, debit)| if debit == VAR_ACCT { amount as i128 } else { -(amount as i128) })
        .sum()
}

/// Close period 1 with force, and check C1 to C3 and C7 to C10. In-period receipts
/// with source ids from `fix_id` fill the negative pools first.
async fn close_and_check(
    pool: &PgPool,
    consumer: &ledger_feed::FeedConsumer,
    n_pools: usize,
    fix_id: i64,
) {
    // C13 — the close posts the queue, and only a wrong entry stops it.
    let mut report = close_with_feed(pool, consumer, 1, true).await;
    if report["step"] == json!("queue") {
        for entry in report["not_posted"]["entries"].as_array().unwrap() {
            assert!(entry["error"].as_str().unwrap().contains("pool_id=9"), "C13 {report}");
            sqlx::query("SELECT ledger_inbox_dismiss($1, 'prop', 'no such pool')")
                .bind(entry["id"].as_i64().unwrap())
                .execute(pool)
                .await
                .unwrap();
        }
        report = close_with_feed(pool, consumer, 1, true).await;
    }
    let wrong: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ledger_inbox i \
          WHERE CASE WHEN posted_at < '2026-07-12T00:00:00+00:00' \
                     THEN (SELECT count(*) FROM trx t \
                            WHERE (t.trx_type, t.source_id) = (i.trx_type, i.source_id)) \
                          <> CASE status WHEN 'done' THEN 1 WHEN 'dismissed' THEN 0 END \
                          OR status IN ('pending', 'failed') \
                     ELSE status = 'dismissed' END",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(wrong, 0, "C13 an entry of the period is not posted");

    // C8 — negative at the period end: force refuses, in-period receipts fix it.
    let negative: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT pool_id, sum(qty)::bigint FROM trx_line \
          WHERE line_type <> 'cost_adjustment_line' AND posted_at < $1::timestamptz \
          GROUP BY pool_id HAVING sum(qty) < 0 ORDER BY pool_id",
    )
    .bind("2026-07-12T00:00:00+00:00")
    .fetch_all(pool)
    .await
    .unwrap();
    if !negative.is_empty() {
        let refused = report;
        assert_eq!(refused["closed"], json!(false), "C8 forced close refuses: {refused}");
        assert_eq!(refused["state"], json!("open"), "C8 a receipt must be possible");
        let named: Vec<Value> =
            negative.iter().map(|(pid, qty)| json!({"pool_id": pid, "qty": qty})).collect();
        assert_eq!(refused["gate"]["negative"], json!(named), "C8 names the negative pools");
        for &(pid, qty) in &negative {
            receipt_at(pool, pid, fix_id + pid, T14, -qty, 77).await;
        }
        report = close_with_feed(pool, consumer, 1, true).await;
    }
    assert_eq!(report["closed"], json!(true), "forced close closes: {report}");

    for p in 0..n_pools {
        let pid = (p + 1) as i64;
        let method = METHODS[p % METHODS.len()];

        if method == "std" {
            // C7 — never settled, never swept.
            assert_eq!(
                count(pool, &format!("SELECT count(*) FROM pool_settlement WHERE pool_id = {pid}"))
                    .await,
                0,
                "C7 std pool {pid} has no settlement row"
            );
            assert_eq!(swept_residue(pool, pid).await, 0, "C7 std pool {pid} never swept");
            continue;
        }

        let in_scope = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM trx_line t \
              WHERE t.pool_id = $1 AND t.line_type <> 'cost_adjustment_line' \
                AND t.posted_at < (($2::date + 1)::timestamp AT TIME ZONE 'UTC'))",
        )
        .bind(pid)
        .bind(PERIOD_END)
        .fetch_one(pool)
        .await
        .unwrap();
        if !in_scope {
            continue; // only next-day activity: not gated, not swept
        }
        if method == "wac" {
            // C10 — exact cost, and nothing left to sweep.
            assert_average_settled(pool, pid, "C10").await;
            assert_eq!(swept_residue(pool, pid).await, 0, "C10 no residue: pool {pid}");
            continue;
        }

        // C1 to C3 — drained to the head, equal to the reference, nothing swept.
        let entries = average_entries(pool, pid).await;
        assert_strict_settled(pool, pid, method == "lifo", &entries, "C2").await;
        assert_eq!(swept_residue(pool, pid).await, 0, "C3 no residue: pool {pid}");
    }

    // C9 — journal dates.
    assert_eq!(misdated_corrections(pool).await, 0, "C9 correction dates");
    let stray_residues = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM posting_line pl JOIN trx_line tl ON tl.id = pl.trx_line_id \
          WHERE tl.line_type = 'cost_adjustment_line' AND tl.qty = 0 \
            AND (pl.posted_at AT TIME ZONE 'UTC')::date <> $1::date",
    )
    .bind(PERIOD_END)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(stray_residues, 0, "C9 residue dates");
}

async fn run_case(
    pool: &PgPool,
    n_pools: usize,
    range: &str,
    ops: &[Op],
    backdates: &[(usize, usize)],
    post_close_pool: usize,
    late: &[(usize, usize, i64, i64)],
) {
    reset_state(pool).await;
    let consumer = reset_feed(pool).await;

    seed_method_pools(pool, &METHODS[..n_pools]).await;
    // The third pool is the average cost pool.
    set_average_range(pool, 3, "-infinity", range).await.unwrap();
    create_period(pool, 1, PERIOD_START, PERIOD_END).await;

    // ── drive the random interleaving ────────────────────────────────────
    for (i, op) in ops.iter().enumerate() {
        let source_id = 1000 + i as i64;
        match *op {
            Op::Receipt { pool_idx, ts_idx, qty, value } => {
                let pid = (pool_idx + 1) as i64;
                submit_at(
                    pool,
                    "po_receipt",
                    source_id,
                    TS_GRID[ts_idx],
                    json!([value_line(pid, "po_receipt_line", qty, value)]),
                )
                .await;
            }
            Op::Deplete { pool_idx, ts_idx, qty } => {
                let pid = (pool_idx + 1) as i64;
                submit_at(
                    pool,
                    "inv_adjustment",
                    source_id,
                    TS_GRID[ts_idx],
                    json!([line(pid, "inv_adjustment_line", -qty, 0)]),
                )
                .await;
            }
            Op::Queue { pool: pid, ts_idx, qty, value } => {
                let (trx_type, entry) = if qty > 0 {
                    ("po_receipt", value_line(pid, "po_receipt_line", qty, value))
                } else {
                    ("inv_adjustment", line(pid, "inv_adjustment_line", qty, 0))
                };
                sqlx::query(
                    "INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines) \
                     VALUES ($1::trx_type, $2, $3::timestamptz, $4)",
                )
                .bind(trx_type)
                .bind(source_id)
                .bind(TS_GRID[ts_idx])
                .bind(json!([entry]))
                .execute(pool)
                .await
                .expect("the queue takes an entry of an open period");
            }
            Op::Drain { limit } => {
                drain(pool, limit).await;
            }
            Op::Ingest => {
                consumer.ingest_once(10_000).await.expect("feed ingest");
            }
            Op::Step => {
                recalc_step(pool).await;
            }
            Op::CrashStep => {
                let mut tx = pool.begin().await.unwrap();
                let _: Value = sqlx::query_scalar("SELECT ledger_recalc_step()")
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                tx.rollback().await.unwrap();
            }
        }
    }

    // ── close: unforced first (gate-report sanity), then forced. The close
    // drains synchronously, so no recalc quiesce is needed — closing amid
    // arbitrary unsettled state is the point. The FEED however must be
    // current (the documented close premise, G1 healthy): the gate reads the
    // floor/frontier state only the feed maintains, so a backdated event
    // whose delivery is still in the slot would be invisible to it. ────────
    let unforced = close_with_feed(pool, &consumer, 1, false).await;
    if unforced["step"] == json!("gate") {
        let negative = unforced["gate"]["negative"] != json!([]);
        let state = if negative { "open" } else { "closing" };
        assert_eq!(unforced["state"], json!(state), "{unforced}");
        // A blocked gate always names its cause: per-pool drain lag, negative
        // pools, or the feed-currency leg (0020) reporting why the slot is not
        // current.
        let names = |arm: &str| unforced["gate"][arm].as_array().is_some_and(|l| !l.is_empty());
        let feed_stale = unforced["gate"]["feed"]["current"] == json!(false);
        assert!(
            names("lagging") || names("negative") || feed_stale,
            "a blocked gate names its cause: {unforced}"
        );
        assert!(
            !feed_stale || unforced["gate"]["feed"]["reason"].is_string(),
            "a stale-feed gate states a reason: {unforced}"
        );
    }
    close_and_check(pool, &consumer, n_pools, 8000).await;

    // C4 — random backdates into the closed period reject for every method.
    for (probe_no, &(pool_idx, ts_idx)) in backdates.iter().enumerate() {
        let pid = (pool_idx + 1) as i64;
        let res = sqlx::query_scalar::<_, i64>("SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)")
            .bind("po_receipt")
            .bind(9000 + probe_no as i64)
            .bind(TS_GRID[ts_idx])
            .bind(json!([line(pid, "po_receipt_line", 1, 7)]))
            .fetch_one(pool)
            .await;
        assert_eq!(
            sqlstate(&res.expect_err("backdate into closed period must reject")),
            "55000",
            "C4 PeriodClosed on backdate probe {probe_no} pool {pid}"
        );
    }

    // C5 — re-close is a pure no-op.
    let gl_before = count(pool, "SELECT count(*) FROM posting_line").await;
    let settlements_before = count(pool, "SELECT count(*) FROM cost_settlement").await;
    let again = close_period(pool, 1, "prop-again", false).await;
    assert_eq!(again["already_closed"], json!(true), "C5 re-close no-ops");
    assert_eq!(count(pool, "SELECT count(*) FROM posting_line").await, gl_before, "C5 no new GL");
    assert_eq!(
        count(pool, "SELECT count(*) FROM cost_settlement").await,
        settlements_before,
        "C5 no new settlement generations"
    );

    // C6 — the pool keeps living past the closed boundary: next-period
    // activity settles on demand and the oracle still matches over the full
    // stream (prefix stability across the close).
    let pid = (post_close_pool + 1) as i64;
    let method = METHODS[post_close_pool % METHODS.len()];
    if method != "std" {
        submit_at(
            pool,
            "po_receipt",
            9100,
            N09,
            json!([line(pid, "po_receipt_line", 6, 55)]),
        )
        .await;
        submit_at(
            pool,
            "inv_adjustment",
            9101,
            N10,
            json!([line(pid, "inv_adjustment_line", -4, 0)]),
        )
        .await;
        // The on-demand settle rides the same feed-maintained floor state as
        // the workers: ingest first, exactly as the continuously running feed
        // would have (a backdated receipt behind the pool's frontier needs its
        // recost floor applied for the R-2 re-cost).
        ingest_all(&consumer).await;
        let settled = settle_pool(pool, pid).await;
        assert_eq!(settled["settled"], json!(true), "C6 settle_pool settles: {settled}");
        if method == "wac" {
            assert_average_settled(pool, pid, "C6").await;
        } else {
            let entries = average_entries(pool, pid).await;
            assert_strict_settled(pool, pid, method == "lifo", &entries, "C6").await;
        }
    }

    // C11 — reopen, late entries, and a new close.
    let report: Value = sqlx::query_scalar("SELECT ledger_reopen_period(1, 'prop', 'late entries')")
        .fetch_one(pool)
        .await
        .expect("C11 reopen");
    assert_eq!(report["reopened"], json!(true), "C11: {report}");
    for (i, &(pool_idx, ts_idx, qty, value)) in late.iter().enumerate() {
        let pid = (pool_idx + 1) as i64;
        let (trx_type, entry) = if qty > 0 {
            ("po_receipt", value_line(pid, "po_receipt_line", qty, value))
        } else {
            ("inv_adjustment", line(pid, "inv_adjustment_line", qty, 0))
        };
        submit_at(pool, trx_type, 9200 + i as i64, TS_GRID[ts_idx], json!([entry])).await;
        if i % 2 == 0 {
            consumer.ingest_once(10_000).await.expect("feed ingest");
            recalc_step(pool).await;
        }
    }
    close_and_check(pool, &consumer, n_pools, 8100).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn close_finalizes_exactly_across_random_workloads() {
    let cases: u32 = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);

    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = case_strategy();

    for case_no in 0..cases {
        let (n_pools, range, ops, backdates, post_close_pool, late) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: pools={n_pools} range={range} post_close_pool={post_close_pool} ops={ops:?} late={late:?}");
        run_case(&pool, n_pools, range, &ops, &backdates, post_close_pool, &late).await;
    }

    drop_feed_slot(&pool).await;
}

#[derive(Clone, Debug)]
enum CalendarOp {
    Create { start: u32, days: u32 },
    Close,
    Reopen,
}

fn calendar_strategy() -> impl Strategy<Value = Vec<CalendarOp>> {
    prop::collection::vec(
        prop_oneof![
            4 => (1u32..=28, 0u32..=3).prop_map(|(start, days)| CalendarOp::Create { start, days }),
            2 => Just(CalendarOp::Close),
            1 => Just(CalendarOp::Reopen),
        ],
        5..40,
    )
}

/// C12. The model is a list of (start, end, closed) in days of one month.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn no_sequence_of_period_changes_blocks_the_next_close() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = calendar_strategy();

    for case_no in 0..cases {
        let ops = strategy.new_tree(&mut runner).expect("generate case").current();
        println!("calendar case {case_no}: {ops:?}");
        reset_state(&pool).await;
        set_feed_required(&pool, false).await;
        let mut model: Vec<(u32, u32, bool)> = Vec::new();
        for op in &ops {
            let frontier = model.iter().filter(|p| p.2).map(|p| p.1).max().unwrap_or(0);
            match *op {
                CalendarOp::Create { start, days } => {
                    let end = start + days;
                    let expected = if start <= frontier {
                        Some("55000")
                    } else if model.iter().any(|p| (start, end) == (p.0, p.1)) {
                        Some("23505")
                    } else if model.iter().any(|p| start <= p.1 && p.0 <= end) {
                        Some("23P01")
                    } else {
                        None
                    };
                    // The id shows the position in the model.
                    let res = sqlx::query(
                        "INSERT INTO accounting_period (id, start_date, end_date, state) \
                         VALUES ($1, '2026-06-30'::date + $2::int, '2026-06-30'::date + $3::int, 'open')",
                    )
                    .bind(model.len() as i64 + 1)
                    .bind(start as i32)
                    .bind(end as i32)
                    .execute(&pool)
                    .await;
                    assert_eq!(res.err().map(|e| sqlstate(&e)).as_deref(), expected, "C12 {op:?}");
                    if expected.is_none() {
                        model.push((start, end, false));
                    }
                }
                CalendarOp::Close => {
                    let next = (0..model.len()).filter(|&i| !model[i].2).min_by_key(|&i| model[i].0);
                    if let Some(i) = next {
                        let report = close_period(&pool, i as i64 + 1, "prop", false).await;
                        assert_eq!(report["closed"], json!(true), "C12 the next close: {report}");
                        model[i].2 = true;
                    }
                }
                CalendarOp::Reopen => {
                    let last = (0..model.len()).filter(|&i| model[i].2).max_by_key(|&i| model[i].0);
                    if let Some(i) = last {
                        let report: Value =
                            sqlx::query_scalar("SELECT ledger_reopen_period($1, 'prop', 'C12')")
                                .bind(i as i64 + 1)
                                .fetch_one(&pool)
                                .await
                                .expect("C12 reopen");
                        assert_eq!(report["reopened"], json!(true), "C12: {report}");
                        model[i].2 = false;
                    }
                }
            }
            let blocked = count(
                &pool,
                "SELECT count(*) FROM accounting_period o WHERE o.state <> 'closed' \
                    AND o.start_date <= (SELECT max(end_date) FROM accounting_period WHERE state = 'closed')",
            )
            .await;
            assert_eq!(blocked, 0, "C12 a period before the frontier after {op:?}");
        }
    }
}

#[derive(Clone, Debug)]
enum SpanOp {
    /// `day` counts from the first day that is not closed.
    Receipt { pool: i64, day: i64, hour: i64, qty: i64, value: i64 },
    Issue { pool: i64, day: i64, hour: i64, qty: i64 },
    Adjust { pool: i64, day: i64, value: i64 },
    /// From location 1 to location 2, so that no circle can exist.
    Transfer { day: i64, later: i64, qty: i64 },
    Step,
    Rest,
    Close,
    Reopen,
    Reseed,
}

fn span_strategy() -> impl Strategy<Value = (&'static str, &'static str, Vec<SpanOp>)> {
    let op = prop_oneof![
        6 => (1i64..=2, 0i64..5, 0i64..20, 1i64..=30, 0i64..=9_000)
            .prop_map(|(pool, day, hour, qty, value)| SpanOp::Receipt { pool, day, hour, qty, value }),
        6 => (1i64..=2, 0i64..5, 0i64..20, 1i64..=20)
            .prop_map(|(pool, day, hour, qty)| SpanOp::Issue { pool, day, hour, qty }),
        1 => (1i64..=2, 0i64..5, -300i64..=900)
            .prop_map(|(pool, day, value)| SpanOp::Adjust { pool, day, value }),
        2 => (0i64..4, 0i64..3, 1i64..=15)
            .prop_map(|(day, later, qty)| SpanOp::Transfer { day, later, qty }),
        3 => Just(SpanOp::Step),
        4 => Just(SpanOp::Rest),
        3 => Just(SpanOp::Close),
        1 => Just(SpanOp::Reopen),
        1 => Just(SpanOp::Reseed),
    ];
    (
        proptest::sample::select(&["fifo", "lifo", "wac", "wac"][..]),
        proptest::sample::select(&AVERAGE_RANGES[..]),
        proptest::collection::vec(op, 12..=40),
    )
}

/// Bring the engine to rest, compare both pools, and count the full replays that
/// started at a saved stock.
async fn rest_and_check(pool: &PgPool, feed: &ledger_feed::FeedConsumer, method: &str) -> usize {
    let mut from_saved = 0;
    for _ in 0..3 {
        ingest_all(feed).await;
        for report in drain_recalc(pool).await {
            assert_eq!(report["escalated"], Value::Null, "C14 a healthy pool never halts: {report}");
            from_saved += usize::from(report["from_closed_state"] == json!(true));
        }
    }
    for pid in 1..=2 {
        if method == "wac" {
            assert_average_settled(pool, pid, "C14").await;
        } else {
            let entries = average_entries(pool, pid).await;
            assert_strict_settled(pool, pid, method == "lifo", &entries, "C14").await;
        }
        assert_closed_state(pool, pid, "C14").await;
    }
    from_saved
}

/// C14. Period n has the days 2n-1 and 2n of July.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_saved_stock_never_changes_a_cost() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = span_strategy();
    let (mut from_saved, mut closes, mut reopens) = (0, 0, 0);

    for case_no in 0..cases {
        let (method, range, ops) = strategy.new_tree(&mut runner).expect("generate case").current();
        println!("saved stock case {case_no}: {method} {range} {ops:?}");
        reset_state(&pool).await;
        let feed = reset_feed(&pool).await;
        for id in 1..=2 {
            seed_pool(&pool, id, 1, id, method, "running_avg").await;
        }
        if method == "wac" {
            set_average_range(&pool, 1, "-infinity", range).await.unwrap();
        }
        for n in 1..=4 {
            let day = |d: i64| format!("2026-07-{d:02}");
            create_period(&pool, n, &day(2 * n - 1), &day(2 * n)).await;
        }
        let mut closed = 0i64;
        for (i, op) in ops.iter().enumerate() {
            let id = 1000 + 10 * i as i64;
            let at = |day: i64, hour: i64| {
                format!("2026-07-{:02}T{hour:02}:00:00+00:00", 2 * closed + 1 + day)
            };
            match *op {
                SpanOp::Receipt { pool: p, day, hour, qty, value } => {
                    let line = value_line(p, "po_receipt_line", qty, value);
                    submit_at(&pool, "po_receipt", id, &at(day, hour), json!([line])).await;
                }
                SpanOp::Issue { pool: p, day, hour, qty } => {
                    deplete_at(&pool, p, id, &at(day, hour), qty).await;
                }
                SpanOp::Adjust { pool: p, day, value } => {
                    // Only a range of days takes an adjustment.
                    let moving = method != "wac" || range == "moving";
                    let result = adjust_at(&pool, p, id, &at(day, 12), value).await;
                    assert!(value == 0 || result.is_err() == moving, "C14 {op:?}: {result:?}");
                }
                SpanOp::Transfer { day, later, qty } => {
                    let shipment = ship_at(&pool, 1, id, &at(day, 10), qty).await.unwrap();
                    arrive_at(&pool, 2, id + 1, &at(day + later, 15), shipment, qty).await.unwrap();
                }
                SpanOp::Step => {
                    feed.ingest_once(10_000).await.expect("feed ingest");
                    recalc_step(&pool).await;
                }
                SpanOp::Rest => from_saved += rest_and_check(&pool, &feed, method).await,
                SpanOp::Close if closed < 4 => {
                    let period = closed + 1;
                    let short: Vec<(i64, i64)> = sqlx::query_as(
                        "SELECT pool_id, sum(qty)::bigint FROM trx_line \
                          WHERE line_type <> 'cost_adjustment_line' AND posted_at < $1::timestamptz \
                          GROUP BY pool_id HAVING sum(qty) < 0",
                    )
                    .bind(at(2, 0))
                    .fetch_all(&pool)
                    .await
                    .unwrap();
                    for (p, qty) in short {
                        receipt_at(&pool, p, id + p, &at(1, 23), -qty, 77).await;
                    }
                    let report = close_with_feed(&pool, &feed, period, true).await;
                    if report["closed"] == json!(true) {
                        closed += 1;
                        closes += 1;
                    } else {
                        let error = report["error"].as_str().unwrap_or_default();
                        assert!(error.contains("UnappliedAdjustment"), "C14 {report}");
                    }
                }
                SpanOp::Reopen if closed > 0 => {
                    let report: Value =
                        sqlx::query_scalar("SELECT ledger_reopen_period($1, 'prop', 'C14')")
                            .bind(closed)
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                    assert_eq!(report["reopened"], json!(true), "C14 {report}");
                    closed -= 1;
                    reopens += 1;
                }
                SpanOp::Reseed => {
                    sqlx::query("SELECT ledger_feed_reseed()").execute(&pool).await.unwrap();
                }
                SpanOp::Close | SpanOp::Reopen => {}
            }
        }
        from_saved += rest_and_check(&pool, &feed, method).await;
    }
    println!("replays from a saved stock: {from_saved}, closes: {closes}, reopens: {reopens}");
    assert!(cases < 10 || (from_saved > 0 && reopens > 0), "the cases are too simple");
    drop_feed_slot(&pool).await;
}
