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
//!   C3  sweep exactness — per swept pool, aggregate value_sum == Σ open-layer
//!       value less the open next-period shortage EXACTLY, and equals the hot
//!       path's commit-order fold minus the telescoped generation deltas minus
//!       the swept residue (both residue sources — banker rounding and the
//!       exact-empty flush — land in the residue GL)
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
    Receipt { pool_idx: usize, ts_idx: usize, qty: i64, unit_cost: i64 },
    Deplete { pool_idx: usize, ts_idx: usize, qty: i64 },
    Ingest,
    Step,
    CrashStep,
}

fn op_strategy(n_pools: usize) -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..n_pools, 0..TS_GRID.len(), 1i64..=40, 1i64..=400)
            .prop_map(|(p, t, qty, unit_cost)| Op::Receipt { pool_idx: p, ts_idx: t, qty, unit_cost }),
        3 => (0..n_pools, 0..TS_GRID.len(), 1i64..=50)
            .prop_map(|(p, t, qty)| Op::Deplete { pool_idx: p, ts_idx: t, qty }),
        2 => Just(Op::Ingest),
        2 => Just(Op::Step),
        1 => Just(Op::CrashStep),
    ]
}

/// (pools, ops, backdate probes (pool_idx, ts_idx ≤ day one), post-close pool)
fn case_strategy() -> impl Strategy<Value = (usize, &'static str, Vec<Op>, Vec<(usize, usize)>, usize)> {
    (1usize..=METHODS.len()).prop_flat_map(|n_pools| {
        (
            Just(n_pools),
            proptest::sample::select(&AVERAGE_RANGES[..]),
            proptest::collection::vec(op_strategy(n_pools), 4..=14),
            proptest::collection::vec((0..n_pools, 0..6usize), 1..=3),
            0..n_pools,
        )
    })
}

/// The pool's physical stream in R-1 order.
async fn physical_events(pool: &PgPool, pid: i64) -> Vec<(i64, i64, i64)> {
    sqlx::query_as(
        "SELECT id, qty, unit_cost FROM trx_line \
          WHERE pool_id = $1 AND line_type <> 'cost_adjustment_line' \
          ORDER BY posted_at, id",
    )
    .bind(pid)
    .fetch_all(pool)
    .await
    .unwrap()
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

/// Oracle-equivalence + derivable-settlement check over a pool's full stream.
async fn assert_oracle_equivalence(pool: &PgPool, pid: i64, method: &str, tag: &str) {
    let events = physical_events(pool, pid).await;
    let reference = reference_walk(method == "lifo", &events);
    let (ref_costings, ref_layers) = (reference.costings, reference.layers);
    for &(dep_id, ref_auth) in &ref_costings {
        assert_eq!(
            authoritative_of(pool, dep_id).await,
            Some(ref_auth),
            "{tag}: authoritative mismatch pool {pid} ({method}) depletion {dep_id}"
        );
    }
    let mut layers: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT layer_id, qty, unit_cost FROM pool_state \
          WHERE pool_id = $1 AND layer_id > 0 ORDER BY layer_id",
    )
    .bind(pid)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected = ref_layers.clone();
    layers.sort();
    expected.sort();
    assert_eq!(layers, expected, "{tag}: layer materialization pool {pid}");
    assert_eq!(
        open_shortage(pool, pid).await,
        (reference.short_qty, reference.short_value),
        "{tag}: open shortage pool {pid}"
    );
}

async fn run_case(
    pool: &PgPool,
    n_pools: usize,
    range: &str,
    ops: &[Op],
    backdates: &[(usize, usize)],
    post_close_pool: usize,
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
            Op::Receipt { pool_idx, ts_idx, qty, unit_cost } => {
                let pid = (pool_idx + 1) as i64;
                submit_at(
                    pool,
                    "po_receipt",
                    source_id,
                    TS_GRID[ts_idx],
                    json!([line(pid, "po_receipt_line", qty, unit_cost)]),
                )
                .await;
            }
            Op::Deplete { pool_idx, ts_idx, qty } => {
                let pid = (pool_idx + 1) as i64;
                let res = sqlx::query_scalar::<_, i64>(
                    "SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)",
                )
                .bind("inv_adjustment")
                .bind(source_id)
                .bind(TS_GRID[ts_idx])
                .bind(json!([line(pid, "inv_adjustment_line", -qty, 0)]))
                .fetch_one(pool)
                .await;
                if let Err(e) = res {
                    assert_eq!(sqlstate(&e), "23000", "only the strict qty gate may reject");
                }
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
    ingest_until_current(pool, &consumer).await;
    let unforced = close_period(pool, 1, "prop", false).await;
    if unforced["closed"] == json!(false) {
        assert_eq!(unforced["state"], json!("closing"), "gate-fail persists closing");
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
        assert_eq!(unforced["closed"], json!(false), "C8 unforced close refuses: {unforced}");
        ingest_until_current(pool, &consumer).await;
        let refused = close_period(pool, 1, "prop", true).await;
        assert_eq!(refused["closed"], json!(false), "C8 forced close refuses: {refused}");
        let named: Vec<Value> =
            negative.iter().map(|(pid, qty)| json!({"pool_id": pid, "qty": qty})).collect();
        assert_eq!(refused["gate"]["negative"], json!(named), "C8 names the negative pools");
        for &(pid, qty) in &negative {
            receipt_at(pool, pid, 8000 + pid, T14, -qty, 77).await;
        }
    }

    // The unforced attempt may itself have written WAL (the `closing` stamp),
    // which leaves the slot behind the next gate's captured LSN — the feed
    // must be current for every close, not just the first (0020).
    ingest_until_current(pool, &consumer).await;
    let report = close_period(pool, 1, "prop", true).await;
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

        let events = physical_events(pool, pid).await;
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

        // C1 — swept pools are drained to head: every depletion settled.
        for &(dep_id, qty, _) in events.iter().filter(|(_, q, _)| *q < 0) {
            assert!(
                authoritative_of(pool, dep_id).await.is_some(),
                "C1 depletion {dep_id} (qty {qty}) of swept pool {pid} is settled"
            );
        }

        // C2 — the reference walk still matches after the close's drain.
        assert_oracle_equivalence(pool, pid, method, "C2").await;

        // C3 — sweep exactness: value_sum == Σ layer value less the value of a
        // shortage that a next-period issue opened, and the full
        // conservation identity including the swept residue holds.
        let (_, _, value_sum) = aggregate(pool, pid).await.expect("aggregate exists");
        assert_eq!(
            value_sum,
            layer_value(pool, pid).await - open_shortage(pool, pid).await.1,
            "C3 value_sum exact at layer value less shortage: pool {pid}"
        );

        let ref_costings = reference_walk(method == "lifo", &events).costings;
        let mut by_commit = events.clone();
        by_commit.sort_by_key(|(id, _, _)| *id);
        let mut hot_qty: i64 = 0;
        let mut hot_value: i128 = 0;
        for &(_, q, c) in &by_commit {
            hot_qty += q;
            if q > 0 {
                hot_value += q as i128 * c as i128;
            } else if hot_qty == 0 {
                hot_value = 0;
            } else {
                hot_value -= (-q) as i128 * c as i128;
            }
        }
        let deltas: i128 = ref_costings
            .iter()
            .map(|&(dep_id, auth)| {
                let (_, q, observed) = *events.iter().find(|(id, _, _)| *id == dep_id).unwrap();
                (auth - observed) as i128 * (-q) as i128
            })
            .sum();
        let residue = swept_residue(pool, pid).await;
        assert_eq!(
            value_sum as i128,
            hot_value - deltas - residue,
            "C3 conservation incl. sweep: pool {pid}"
        );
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
            assert_oracle_equivalence(pool, pid, method, "C6").await;
        }
    }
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
        let (n_pools, range, ops, backdates, post_close_pool) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: pools={n_pools} range={range} post_close_pool={post_close_pool} ops={ops:?}");
        run_case(&pool, n_pools, range, &ops, &backdates, post_close_pool).await;
    }

    drop_feed_slot(&pool).await;
}
