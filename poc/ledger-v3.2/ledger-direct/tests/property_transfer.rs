//! Property net for transfers (design-v3.2 §5.1d).
//!
//! Each case has one item at three locations, dates from 2026-06-26 to
//! 2026-07-10, and a June period. In a random order it enters receipts, issues,
//! shipments, arrivals and manual adjustments, changes the range of the item, and
//! runs the feed and the engine.
//!
//!   X1  after the engine is at rest, the pools that it stopped are exactly the
//!       pools that a plain search finds on a circle or after one
//!   X2  every pool that does not wait for a stopped pool equals an independent calculation of the whole item:
//!       issues, transfer receipts, journal, stock
//!   X3  a repeated pass writes nothing
//!   X4  June closes, or the report or the error names a reason that the
//!       independent calculation also finds
//!   X5  entries after the close never change a June cost, and no pool halts
//!   X6  a transfer that arrived in full leaves nothing in transit

mod common;

use common::*;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::{json, Value};
use sqlx::PgPool;

const RANGES: [&str; 5] = ["moving", "1", "3", "7", "period"];
const POOLS: [i64; 3] = [1, 2, 3];

#[derive(Clone, Debug)]
enum Op {
    Receipt { pool: i64, day: u32, qty: i64, unit_cost: i64 },
    Issue { pool: i64, day: u32, qty: i64 },
    Adjust { pool: i64, day: u32, value: i64 },
    Ship { pool: i64, day: u32, qty: i64 },
    /// Receive a part of an open shipment, some days later.
    Arrive { pick: usize, pool: i64, later: u32, percent: i64 },
    /// Ship, receive, and ship a part back, all within some days.
    Return { from: i64, to: i64, day: u32, later: u32, qty: i64 },
    SetRange { range: &'static str },
    Ingest,
    Step,
    Rest,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let pool = proptest::sample::select(&POOLS[..]);
    let range = proptest::sample::select(&RANGES[..]);
    prop_oneof![
        4 => (pool.clone(), 0u32..15, 1i64..=30, 0i64..=400)
            .prop_map(|(pool, day, qty, unit_cost)| Op::Receipt { pool, day, qty, unit_cost }),
        3 => (pool.clone(), 0u32..15, 1i64..=15).prop_map(|(pool, day, qty)| Op::Issue { pool, day, qty }),
        1 => (pool.clone(), 0u32..15, -500i64..=900)
            .prop_map(|(pool, day, value)| Op::Adjust { pool, day, value }),
        5 => (pool.clone(), 0u32..15, 1i64..=20).prop_map(|(pool, day, qty)| Op::Ship { pool, day, qty }),
        7 => (any::<usize>(), pool.clone(), 0u32..4, prop_oneof![Just(100i64), 1i64..=100])
            .prop_map(|(pick, pool, later, percent)| Op::Arrive { pick, pool, later, percent }),
        2 => (pool.clone(), 1i64..3, 0u32..12, 0u32..3, 1i64..=12).prop_map(
            |(from, step, day, later, qty)| Op::Return {
                from,
                to: (from - 1 + step) % 3 + 1,
                day,
                later,
                qty,
            }
        ),
        1 => range.prop_map(|range| Op::SetRange { range }),
        2 => Just(Op::Rest),
        2 => Just(Op::Ingest),
        3 => Just(Op::Step),
    ]
}

/// Day 0 is 2026-06-26, day 5 is 2026-07-01.
fn stamp(day: u32, op: usize) -> String {
    let (month, date) = if day < 5 { (6, 26 + day) } else { (7, day - 4) };
    format!("2026-{month:02}-{date:02}T{:02}:{:02}:00+00:00", op / 60 % 24, op % 60)
}

struct Shipment {
    line: i64,
    from: i64,
    day: u32,
    open: i64,
}

struct Case {
    method: &'static str,
    shipments: Vec<Shipment>,
}

/// An error that the rules allow. Every other error fails the case.
fn allow<T>(res: Result<T, sqlx::Error>, codes: &[&str], what: &str) -> Option<T> {
    res.inspect_err(|e| assert!(codes.contains(&sqlstate(e).as_str()), "{what}: {e}")).ok()
}

async fn apply(
    pool: &PgPool,
    consumer: &ledger_feed::FeedConsumer,
    case: &mut Case,
    op_no: usize,
    op: &Op,
) {
    let id = op_no as i64;
    match *op {
        Op::Receipt { pool: p, day, qty, unit_cost } => {
            let line = line(p, "po_receipt_line", qty, unit_cost);
            allow(submit_line(pool, "po_receipt", id, &stamp(day, op_no), line).await, &["55000"], "receipt");
        }
        Op::Issue { pool: p, day, qty } => {
            let line = line(p, "inv_adjustment_line", -qty, 0);
            let res = submit_line(pool, "inv_adjustment", id, &stamp(day, op_no), line).await;
            allow(res, &["23000", "55000"], "issue");
        }
        Op::Adjust { pool: p, day, value } => {
            if value != 0 && case.method == "wac" {
                let res = adjust_at(pool, p, id, &stamp(day, op_no), value).await;
                allow(res, &["22023", "55000"], "adjustment");
            }
        }
        Op::Ship { pool: p, day, qty } => {
            let res = ship_at(pool, p, id, &stamp(day, op_no), qty).await;
            if let Some(line) = allow(res, &["23000", "55000"], "shipment") {
                case.shipments.push(Shipment { line, from: p, day, open: qty });
            }
        }
        Op::Arrive { pick, pool: to, later, percent } => {
            let mut open: Vec<&mut Shipment> =
                case.shipments.iter_mut().filter(|s| s.open > 0 && s.from != to).collect();
            if open.is_empty() {
                return;
            }
            let n = open.len();
            let s = &mut open[pick % n];
            let qty = (s.open * percent / 100).max(1);
            // The stamp of a later operation is later on the same day.
            let res = arrive_at(pool, to, id, &stamp(s.day + later, op_no), s.line, qty).await;
            if allow(res, &["55000"], "arrival").is_some() {
                s.open -= qty;
            }
        }
        Op::Return { from, to, day, later, qty } => {
            let errors = ["23000", "55000"];
            let back = (to, from, day + later, qty / 2 + 1, id + 100_000);
            for (from, to, day, qty, id) in [(from, to, day, qty, id), back] {
                let out = ship_at(pool, from, id, &stamp(day, op_no), qty).await;
                let Some(line) = allow(out, &errors, "shipment") else { return };
                let arrival = arrive_at(pool, to, id, &stamp(day, op_no), line, qty).await;
                allow(arrival, &errors, "arrival");
            }
        }
        Op::SetRange { range } => {
            if case.method == "wac" {
                for from in ["2026-06-01", "2026-07-01"] {
                    allow(set_average_range(pool, 1, from, range).await, &["55000"], "range");
                }
            }
        }
        Op::Ingest => {
            consumer.ingest_once(10_000).await.expect("feed ingest");
        }
        Op::Step => {
            recalc_step(pool).await;
        }
        Op::Rest => {
            ingest_all(consumer).await;
            drain_recalc(pool).await;
        }
    }
}

/// Bring the engine to rest and compare. Returns the stopped pools.
async fn quiesce(
    pool: &PgPool,
    consumer: &ledger_feed::FeedConsumer,
    case: &Case,
    tag: &str,
) -> Vec<i64> {
    for _ in 0..12 {
        ingest_all(consumer).await;
        drain_recalc(pool).await;
        ingest_all(consumer).await;
        let open = count(pool, "SELECT count(*) FROM recalc_queue").await
            + count(
                pool,
                "SELECT count(*) FROM pool_settlement \
                  WHERE recost_floor_posted_at IS NOT NULL AND circle_trx_line_id IS NULL",
            )
            .await;
        if open > 0 {
            continue;
        }
        let streams = item_entries(pool, 1).await;
        let on_circle = circle_pools(&streams);
        let stopped: Vec<i64> =
            sqlx::query_scalar("SELECT pool_id FROM transfer_circles ORDER BY pool_id")
                .fetch_all(pool)
                .await
                .unwrap();
        // The engine can also cost a pool before the last arrival closes the
        // circle. That pool is then right for the cost of its receipts so far, and
        // another pool of the circle is stopped.
        assert!(stopped.iter().all(|p| on_circle.contains(p)), "X1 {tag}: {stopped:?} {on_circle:?}");
        assert_eq!(stopped.is_empty(), on_circle.is_empty(), "X1 {tag}: {on_circle:?}");
        // A pool that received goods from a stopped pool keeps the last known cost
        // until the circle ends.
        let mut waiting = on_circle.clone();
        for _ in POOLS {
            for (p, entries) in &streams {
                let from = |s: i64| *streams.iter().find(|x| x.1.iter().any(|e| e.id == s)).unwrap().0;
                if entries.iter().filter_map(|e| e.shipment).any(|s| waiting.contains(&from(s))) {
                    waiting.push(*p);
                }
            }
        }
        for p in POOLS.into_iter().filter(|p| !waiting.contains(p)) {
            if case.method == "wac" {
                assert_average_settled(pool, p, tag).await;
            } else {
                assert_strict_settled(pool, p, case.method, &streams[&p], tag).await;
            }
            let again = settle_pool(pool, p).await;
            assert_eq!(again["settlements_written"], json!(0), "X3 {tag}: pool {p}");
        }
        if on_circle.is_empty() {
            assert_in_transit(pool, case.method, tag).await;
        }
        return on_circle;
    }
    panic!("{tag}: the engine does not come to rest");
}

async fn assert_strict_settled(
    pool: &PgPool,
    pool_id: i64,
    method: &str,
    entries: &[AverageEntry],
    tag: &str,
) {
    if entries.is_empty() {
        return;
    }
    let reference = reference_walk(method == "lifo", &strict_events(entries));
    for (id, cost) in reference.costings {
        assert_eq!(authoritative_of(pool, id).await, Some(cost), "X2 {tag}: issue {id}");
    }
    let mut layers: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT layer_id, qty, unit_cost FROM pool_state WHERE pool_id = $1 AND layer_id > 0",
    )
    .bind(pool_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected = reference.layers;
    layers.sort_unstable();
    expected.sort_unstable();
    assert_eq!(layers, expected, "X2 {tag}: layers, pool {pool_id}");
    let short = open_shortage(pool, pool_id).await;
    assert_eq!(short, (reference.short_qty, reference.short_value), "X2 {tag}: pool {pool_id}");
    assert_transfer_receipts(pool, pool_id, entries, tag).await;
}

/// X6, from the final values. For average cost also from the journal.
async fn assert_in_transit(pool: &PgPool, method: &str, tag: &str) {
    let left: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT s.id, \
                (SELECT sum(CASE WHEN g.credit_account = $1 THEN g.amount ELSE -g.amount END)::bigint \
                   FROM trx_line l JOIN posting_line g ON g.trx_line_id = l.id \
                  WHERE s.id IN (l.id, l.source_trx_line_id, l.shipment_line_id) \
                     OR l.source_trx_line_id IN (SELECT id FROM trx_line WHERE shipment_line_id = s.id)) \
           FROM trx_line s \
          WHERE s.line_type = 'transfer_shipment_line' AND $2 = 'wac' \
            AND -s.qty = (SELECT sum(qty) FROM trx_line WHERE shipment_line_id = s.id)",
    )
    .bind(INV_ACCT)
    .bind(method)
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(left.iter().all(|l| l.1 == 0), "X6 {tag}: {left:?}");
}

async fn june_costs(pool: &PgPool) -> Vec<(i64, i64, i64)> {
    sqlx::query_as(
        "SELECT cs.depletion_trx_line_id, cs.recalc_generation, cs.authoritative_value \
           FROM cost_settlement cs JOIN trx_line t ON t.id = cs.depletion_trx_line_id \
          WHERE t.posted_at < '2026-07-01T00:00:00Z' ORDER BY 1, 2",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[derive(Default, Debug)]
struct Seen {
    closed: u32,
    circles: u32,
}

async fn run_case(
    pool: &PgPool,
    method: &'static str,
    initial: &str,
    before: &[Op],
    after: &[Op],
    seen: &mut Seen,
) {
    reset_state(pool).await;
    let consumer = reset_feed(pool).await;
    for p in POOLS {
        seed_pool(pool, p, 1, p, method, "running_avg").await;
    }
    create_period(pool, 1, "2026-06-01", "2026-06-30").await;
    if method == "wac" {
        set_average_range(pool, 1, "-infinity", initial).await.unwrap();
    }
    receipt_at(pool, 1, 9001, "2026-06-20T08:00:00+00:00", 60, 130).await;
    receipt_at(pool, 2, 9002, "2026-06-20T08:00:00+00:00", 7, 31).await;
    let mut case = Case { method, shipments: Vec::new() };
    for (i, op) in before.iter().enumerate() {
        apply(pool, &consumer, &mut case, i + 1, op).await;
    }
    let circle = quiesce(pool, &consumer, &case, "before the close").await;
    seen.circles += u32::from(!circle.is_empty());

    let streams = item_entries(pool, 1).await;
    let june_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM trx_line WHERE posted_at < '2026-07-01T00:00:00Z' \
            AND line_type <> 'cost_adjustment_line'",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let in_june = |id: i64| june_ids.contains(&id);
    let mut negative = false;
    let mut unapplied = false;
    for entries in streams.values() {
        let june = entries.iter().filter(|e| in_june(e.id));
        negative |= june.map(|e| e.qty).sum::<i64>() < 0;
        unapplied |= method == "wac"
            && reference_average(entries).unapplied.is_some_and(|(id, _)| in_june(id));
    }
    let blocked =
        circle.iter().any(|p| streams[p].iter().any(|e| in_june(e.id)));
    let close = loop {
        ingest_until_current(pool, &consumer).await;
        let close = sqlx::query_scalar::<_, Value>("SELECT ledger_close_period(1, 'prop', true)")
            .fetch_one(pool)
            .await;
        match &close {
            Ok(report) if report["gate"]["feed"]["current"] == json!(false) => continue,
            _ => break close,
        }
    };
    match close {
        Ok(report) => {
            assert_eq!(report["closed"], json!(!negative), "X4 {report}");
            if negative {
                return;
            }
            assert!(!blocked && !unapplied, "X4 closed over {circle:?} {unapplied}");
        }
        Err(e) => {
            let named = (blocked && e.to_string().contains("TransferCircle"))
                || (unapplied && e.to_string().contains("UnappliedAdjustment"));
            assert!(named, "X4 {e}");
            return;
        }
    }
    seen.closed += 1;

    let frozen = june_costs(pool).await;
    for (i, op) in after.iter().enumerate() {
        apply(pool, &consumer, &mut case, 500 + i, op).await;
    }
    quiesce(pool, &consumer, &case, "after the close").await;
    assert_eq!(june_costs(pool).await, frozen, "X5 a closed cost changed");
    assert_eq!(count(pool, "SELECT count(*) FROM recalc_escalation").await, 0, "X5 a pool halted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn transfers_match_an_independent_replay_of_the_item() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let strategy = (
        prop_oneof![4 => Just("wac"), 1 => Just("fifo"), 1 => Just("lifo")],
        proptest::sample::select(&RANGES[..]),
        proptest::collection::vec(op_strategy(), 5..=30),
        proptest::collection::vec(op_strategy(), 0..=12),
    );
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let mut seen = Seen::default();
    for case_no in 0..cases {
        let (method, initial, before, after) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: {method} {initial} before={before:?} after={after:?}");
        run_case(&pool, method, initial, &before, &after, &mut seen).await;
    }
    println!("{cases} cases: {seen:?}");
    assert!(cases < 30 || (seen.closed > 0 && seen.circles > 0), "{seen:?}");
    drop_feed_slot(&pool).await;
}
