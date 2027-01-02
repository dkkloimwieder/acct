//! Property test for `ledger_recalc_step` (acct-1cer convention) — the
//! recalc-vs-strict-replay equivalence net.
//!
//! Each case drives the REAL loop — `ledger_submit_trx` → logical slot →
//! dirty-set → `ledger_recalc_step` — with a random pool population (fifo /
//! lifo / wac / std), random receipt/depletion streams over a random business-date
//! grid (so backdating and same-date id-tiebreaks arise naturally from ops
//! whose business date precedes already-settled events), and randomly
//! interleaved feed ingests, engine steps, and rolled-back steps (crash
//! simulation). After quiescing (ingest+drain until nothing moves — bounded,
//! so a floor/requeue livelock fails the test), it checks:
//!
//!   R1  oracle equivalence — per fifo/lifo pool, an INDEPENDENT
//!       unit-by-unit walk over the pool's physical events in (posted_at, id)
//!       order (only `banker_div` is shared) matches every depletion's
//!       max-generation authoritative value, regardless of how the engine
//!       split the work across incremental/full/re-cost passes
//!   R2  layer materialization — persisted `pool_state.layer_id > 0` rows
//!       equal the reference walk's final open layers, the recorded shortage
//!       equals the walk's, and layer quantity less shortage == on-hand
//!   R3  value reconciliation — aggregate value_sum == the value of the open
//!       layers less the open shortage, exactly, and the inventory account
//!       has the same value; each depletion's settlements are one chain from
//!       its observed value to the reference value, with a correction iff a step
//!       moved, and all its journal rows add up to the reference value
//!   R4  bookkeeping at rest — settled_through == the pool's physical stream
//!       head, no recost floor, empty queue
//!   R5  idempotency — re-marking every pool dirty produces pure no-op
//!       passes: nothing written, no generation bump, no correction
//!   R6  derivability — every max-generation settlement reproduces its
//!       authoritative value from its consumption rows + uncovered remainder
//!       at the depletion's observed cost
//!   R7  method isolation — std pools never gain settlement state
//!   R8  generation monotonicity — sampled after every op, quiesce round,
//!       and the R5 re-drain: a pool's committed recalc_generation never
//!       decreases (committed generations key cost_layer_consumption's
//!       primary key, so a regression wedges the next genuine re-cost)
//!   R9  backpressure stays off — sampled with R8: under the default bounds
//!       (200/20) these case sizes never approach the bound, so the throttled
//!       set must remain empty throughout (recalc-c §5 "stays off otherwise";
//!       a counter-residue bug would surface here as a spurious engage)
//!   R10 correction dates — the journal row of every correction has the date of
//!       its issue, and its line keeps the time of the run
//!   R11 average cost — every issue's recorded value, and the sum of its journal
//!       rows, equals an independent moving average in (posted_at, id) order;
//!       the inventory account equals the stock's value, and an empty pool has
//!       none
//!   R12 arrival order — the same average cost events, entered in date order or
//!       in a random order with engine passes between, end with the same cost for
//!       every issue, and the date order needs no correction at all
//!   R13 wait after a late entry — half of the cases run with a wait of one hour,
//!       which ends before the quiesce. No step claims a pool that waits, every
//!       pool that waits has a floor and a mark, and R1 to R11 hold unchanged
//!
//! This is where the engine's plumbing (scan bounds, R-1 ordering, floor
//! races, generation deltas, loopback filtering) has to hold under shapes no
//! hand-written case anticipates.

mod common;

use common::*;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::HashMap;

const TS_GRID: [&str; 6] = [T09, T10, T11, T12, T13, T14];
const METHODS: [&str; 4] = ["fifo", "lifo", "wac", "std"];
const AVERAGE_RANGES: [&str; 5] = ["moving", "1", "3", "7", "period"];

#[derive(Clone, Debug)]
enum Op {
    Receipt { pool_idx: usize, ts_idx: usize, qty: i64, value: i64 },
    Deplete { pool_idx: usize, ts_idx: usize, qty: i64 },
    /// Manual adjustment of the average cost pool, if it has a range.
    Adjust { ts_idx: usize, value: i64 },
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
        1 => (0..TS_GRID.len(), -300i64..=300)
            .prop_map(|(t, value)| Op::Adjust { ts_idx: t, value }),
        2 => Just(Op::Ingest),
        2 => Just(Op::Step),
        1 => Just(Op::CrashStep),
    ]
}

fn case_strategy() -> impl Strategy<Value = (usize, &'static str, bool, Vec<Op>)> {
    (1usize..=METHODS.len()).prop_flat_map(|n_pools| {
        (
            Just(n_pools),
            proptest::sample::select(&AVERAGE_RANGES[..]),
            any::<bool>(),
            proptest::collection::vec(op_strategy(n_pools), 4..=14),
        )
    })
}

/// R8 — sample every pool's committed generation against its running max.
/// R9 — piggybacked: the throttled set stays empty at these case sizes.
async fn assert_gen_monotonic(pool: &PgPool, max_gen: &mut HashMap<i64, i64>) {
    let gens: Vec<(i64, i64)> =
        sqlx::query_as("SELECT pool_id, recalc_generation FROM pool_settlement")
            .fetch_all(pool)
            .await
            .unwrap();
    for (pid, g) in gens {
        let prior = max_gen.entry(pid).or_insert(0);
        assert!(g >= *prior, "R8 generation regressed on pool {pid}: {prior} -> {g}");
        *prior = g;
    }
    let engaged: i64 = sqlx::query_scalar("SELECT count(*) FROM recalc_backpressure")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(engaged, 0, "R9 backpressure engaged under a workload far below the bound");
}

/// R13 — one step, which must leave the waiting pools alone.
async fn step_and_check_waits(pool: &PgPool) {
    let waiting: Vec<(i64, bool)> = sqlx::query_as(
        "SELECT w.pool_id, ps.recost_floor_posted_at IS NOT NULL \
                       AND EXISTS (SELECT 1 FROM recalc_queue q WHERE q.pool_id = w.pool_id) \
           FROM recalc_waiting w JOIN pool_settlement ps ON ps.pool_id = w.pool_id",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let report = recalc_step(pool).await;
    for (pid, marked) in waiting {
        assert!(marked, "R13 pool {pid} waits without a floor or a mark");
        assert_ne!(report["pool_id"], json!(pid), "R13 a step claimed a waiting pool");
    }
}

async fn run_case(pool: &PgPool, n_pools: usize, range: &str, waits: bool, ops: &[Op]) {
    reset_state(pool).await;
    let consumer = reset_feed(pool).await;
    let mut max_gen: HashMap<i64, i64> = HashMap::new();

    seed_method_pools(pool, &METHODS[..n_pools]).await;
    if waits {
        set_late_entry_wait(pool, "1 hour").await;
    }
    // The third pool is the average cost pool.
    set_average_range(pool, 3, "-infinity", range).await.unwrap();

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
            Op::Adjust { ts_idx, value } => {
                if n_pools >= 3 && range != "moving" && value != 0 {
                    adjust_at(pool, 3, source_id, TS_GRID[ts_idx], value).await.unwrap();
                }
            }
            Op::Ingest => {
                consumer.ingest_once(10_000).await.expect("feed ingest");
            }
            Op::Step => step_and_check_waits(pool).await,
            Op::CrashStep => {
                let mut tx = pool.begin().await.unwrap();
                let _: Value = sqlx::query_scalar("SELECT ledger_recalc_step()")
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                tx.rollback().await.unwrap();
            }
        }
        assert_gen_monotonic(pool, &mut max_gen).await;
    }

    set_late_entry_wait(pool, "0").await;

    // ── quiesce: ingest + drain until nothing moves. Bounded — a pool that
    // never settles (floor/requeue livelock) is a failure, not a wait. ──────
    let mut rounds = 0;
    loop {
        rounds += 1;
        assert!(rounds <= 12, "quiesce did not converge — floor/requeue livelock?");
        let mut inserts = 0usize;
        loop {
            let r = consumer.ingest_once(10_000).await.expect("feed ingest");
            inserts += r.inserts;
            if r.messages == 0 {
                break;
            }
        }
        let passes = drain_recalc(pool).await;
        assert_gen_monotonic(pool, &mut max_gen).await;
        let floors = count(
            pool,
            "SELECT count(*) FROM pool_settlement WHERE recost_floor_posted_at IS NOT NULL",
        )
        .await;
        let queued = count(pool, "SELECT count(*) FROM recalc_queue").await;
        if inserts == 0 && passes.is_empty() && floors == 0 && queued == 0 {
            break;
        }
    }

    // ── invariants ────────────────────────────────────────────────────────
    for p in 0..n_pools {
        let pid = (p + 1) as i64;
        let method = METHODS[p % METHODS.len()];

        if method == "std" {
            // R7 — the engine never grows settlement state for a method whose
            // hot path cost is final.
            assert_eq!(
                count(
                    pool,
                    &format!("SELECT count(*) FROM pool_settlement WHERE pool_id = {pid}")
                )
                .await,
                0,
                "R7 std pool has no settlement row"
            );
            continue;
        }
        if method == "wac" {
            // R11 — R1 to R4 for an average cost pool.
            assert_average_settled(pool, pid, "R11").await;
            continue;
        }

        // R1 to R4 and R6.
        let entries = average_entries(pool, pid).await;
        assert_strict_settled(pool, pid, method == "lifo", &entries, "R1").await;
    }

    // R10 — correction dates.
    assert_eq!(misdated_corrections(pool).await, 0, "R10 correction dates");

    // R5 — idempotency: re-mark everything, drain, nothing may move.
    let gens_before: Vec<(i64, i64)> =
        sqlx::query_as("SELECT pool_id, recalc_generation FROM pool_settlement ORDER BY pool_id")
            .fetch_all(pool)
            .await
            .unwrap();
    let settlements_before = count(pool, "SELECT count(*) FROM cost_settlement").await;
    for p in 0..n_pools {
        mark_dirty(pool, (p + 1) as i64).await;
    }
    for report in drain_recalc(pool).await {
        if report["skipped"] != Value::Null {
            continue; // std pools drain as method no-ops
        }
        assert_eq!(report["settlements_written"], json!(0), "R5 re-run writes nothing");
        assert_eq!(report["adjustments_posted"], json!(0), "R5 re-run posts nothing");
    }
    let gens_after: Vec<(i64, i64)> =
        sqlx::query_as("SELECT pool_id, recalc_generation FROM pool_settlement ORDER BY pool_id")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(gens_before, gens_after, "R5 no generation bump on no-op passes");
    assert_eq!(
        count(pool, "SELECT count(*) FROM cost_settlement").await,
        settlements_before,
        "R5 settlement history unchanged"
    );
    assert_gen_monotonic(pool, &mut max_gen).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn recalc_matches_strict_replay_across_random_interleavings() {
    let cases: u32 = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);

    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = case_strategy();

    for case_no in 0..cases {
        let (n_pools, range, waits, ops) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: pools={n_pools} range={range} waits={waits} ops={ops:?}");
        run_case(&pool, n_pools, range, waits, &ops).await;
    }

    drop_feed_slot(&pool).await;
}

/// R12. Times are distinct, so the date order is total. The first pool gets
/// the events in date order: there the hot path's SQL estimate is already
/// exact, which also tests the engine against an independent implementation.
async fn run_order_case(pool: &PgPool, ops: &[(i64, i64, bool)], arrival: &[u32], steps: &[bool]) {
    reset_state(pool).await;
    seed_method_pools(pool, &["wac", "wac"]).await;
    let mut on_hand = 0;
    let events: Vec<(String, i64, i64)> = ops
        .iter()
        .enumerate()
        .filter_map(|(i, &(qty, value, issue))| {
            let qty = if issue { -qty.min(on_hand) } else { qty };
            on_hand += qty;
            (qty != 0).then(|| (format!("2026-07-11T10:{i:02}:00+00:00"), qty, value))
        })
        .collect();

    let mut source_id = 0;
    for (at, qty, value) in &events {
        source_id += 1;
        if *qty > 0 {
            let line = value_line(1, "po_receipt_line", *qty, *value);
            submit_at(pool, "po_receipt", source_id, at, json!([line])).await;
        } else {
            deplete_at(pool, 1, source_id, at, -qty).await;
        }
    }

    // Random arrival: an issue that the quantity gate refuses waits its turn.
    let mut waiting: Vec<usize> = (0..events.len()).collect();
    waiting.sort_by_key(|&i| (arrival[i], i));
    let mut stock = 0;
    let mut turn = 0;
    while !waiting.is_empty() {
        let next = waiting.iter().position(|&i| stock + events[i].1 >= 0).expect("a receipt is left");
        let (at, qty, value) = &events[waiting.remove(next)];
        stock += qty;
        source_id += 1;
        if *qty > 0 {
            let line = value_line(2, "po_receipt_line", *qty, *value);
            submit_at(pool, "po_receipt", source_id, at, json!([line])).await;
        } else {
            deplete_at(pool, 2, source_id, at, -qty).await;
        }
        if steps[turn] {
            // What a feed delivery does: a floor below the frontier, and a mark.
            sqlx::query(
                "UPDATE pool_settlement SET recost_floor_posted_at = t.posted_at, \
                        recost_floor_id = t.id \
                   FROM (SELECT posted_at, id FROM trx_line WHERE pool_id = 2 \
                          ORDER BY posted_at, id LIMIT 1) t WHERE pool_id = 2",
            )
            .execute(pool)
            .await
            .unwrap();
            settle_pool(pool, 2).await;
        }
        turn += 1;
    }
    sqlx::query("SELECT ledger_feed_reseed()").execute(pool).await.unwrap();
    let in_order = settle_pool(pool, 1).await;
    assert_eq!(in_order["adjustments_posted"], json!(0), "R12 date order needs no correction");
    settle_pool(pool, 2).await;
    assert_average_settled(pool, 1, "R12 date order").await;
    assert_average_settled(pool, 2, "R12 random order").await;

    let costs = |pid: i64| {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT DISTINCT ON (t.posted_at) t.posted_at::text, cs.authoritative_value \
               FROM cost_settlement cs JOIN trx_line t ON t.id = cs.depletion_trx_line_id \
              WHERE t.pool_id = $1 ORDER BY t.posted_at, cs.recalc_generation DESC",
        )
        .bind(pid)
        .fetch_all(pool)
    };
    assert_eq!(costs(1).await.unwrap(), costs(2).await.unwrap(), "R12 cost per issue");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn average_cost_does_not_depend_on_the_order_of_arrival() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    const N: usize = 12;
    let strategy = (
        proptest::collection::vec((1i64..=30, 0i64..=9_000, any::<bool>()), N),
        proptest::collection::vec(any::<u32>(), N),
        proptest::collection::vec(any::<bool>(), N),
    );
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    for case_no in 0..cases {
        let (ops, arrival, steps) = strategy.new_tree(&mut runner).expect("generate").current();
        println!("case {case_no}: ops={ops:?} arrival={arrival:?} steps={steps:?}");
        run_order_case(&pool, &ops, &arrival, &steps).await;
    }
}
