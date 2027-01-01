//! Property net for the period weighted average (design-v3.2 §5.1c).
//!
//! Each case has one item at two locations, dates from 2026-06-26 to 2026-07-12,
//! and a June period. In a random order it enters receipts, issues and manual
//! adjustments, changes the range of the item, creates or deletes the July
//! period, and runs the feed and the engine. June ends on a Tuesday. The July
//! period starts on Wednesday 2026-07-08, so it splits a week and the uncovered
//! days after June.
//!
//!   A1  after the engine is at rest, every issue, the checkpoint, the journal and
//!       the aggregate equal an independent average that reads the configuration
//!       on its own (`assert_average_settled`)
//!   A2  a repeated pass writes nothing
//!   A3  June closes, or the report or the error names negative stock or an
//!       unapplied adjustment that the reference also finds
//!   A4  entries and changes after the close never change the cost of a June issue

mod common;

use common::*;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::{json, Value};
use sqlx::PgPool;

const RANGES: [&str; 4] = ["moving", "day", "week", "period"];
const POOLS: [i64; 2] = [1, 2];

#[derive(Clone, Debug)]
enum Op {
    Receipt { pool: i64, day: u32, qty: i64, unit_cost: i64 },
    Issue { pool: i64, day: u32, qty: i64 },
    Adjust { pool: i64, day: u32, value: i64 },
    /// From 2026-06-01 or 2026-07-08. Refused if no open period starts there.
    SetRange { july: bool, range: &'static str },
    /// Create the July period, or delete it if it exists.
    ToggleJuly,
    Ingest,
    Step,
    /// Bring the feed and the engine to rest, so that the next change must queue
    /// the pools itself.
    Rest,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let pool = proptest::sample::select(&POOLS[..]);
    let range = proptest::sample::select(&RANGES[..]);
    prop_oneof![
        5 => (pool.clone(), 0u32..17, 1i64..=30, 0i64..=400)
            .prop_map(|(pool, day, qty, unit_cost)| Op::Receipt { pool, day, qty, unit_cost }),
        5 => (pool.clone(), 0u32..17, 1i64..=25).prop_map(|(pool, day, qty)| Op::Issue { pool, day, qty }),
        2 => (pool, 0u32..17, -900i64..=900)
            .prop_map(|(pool, day, value)| Op::Adjust { pool, day, value }),
        2 => (any::<bool>(), range).prop_map(|(july, range)| Op::SetRange { july, range }),
        2 => Just(Op::ToggleJuly),
        2 => Just(Op::Rest),
        2 => Just(Op::Ingest),
        3 => Just(Op::Step),
    ]
}

/// Day 0 is 2026-06-26, day 5 is 2026-07-01.
fn stamp(day: u32, op: usize) -> String {
    let (month, date) = if day < 5 { (6, 26 + day) } else { (7, day - 4) };
    format!("2026-{month:02}-{date:02}T{:02}:00:00+00:00", op % 24)
}

/// An error that the rules allow. Every other error fails the case.
fn allow<T>(res: Result<T, sqlx::Error>, codes: &[&str], what: &str) -> bool {
    match res {
        Ok(_) => true,
        Err(e) => {
            assert!(codes.contains(&sqlstate(&e).as_str()), "{what}: {e}");
            false
        }
    }
}

async fn apply(pool: &PgPool, consumer: &ledger_feed::FeedConsumer, source_id: usize, op: &Op) {
    let id = source_id as i64;
    match *op {
        Op::Receipt { pool: p, day, qty, unit_cost } => {
            let res = submit_raw(pool, id, &stamp(day, source_id), p, qty, unit_cost).await;
            allow(res, &["55000"], "receipt"); // a closed date, after the close
        }
        Op::Issue { pool: p, day, qty } => {
            let res = submit_raw(pool, id, &stamp(day, source_id), p, -qty, 0).await;
            allow(res, &["23000", "55000"], "issue");
        }
        Op::Adjust { pool: p, day, value } => {
            if value != 0 {
                let res = adjust_at(pool, p, id, &stamp(day, source_id), value).await;
                allow(res, &["22023", "55000"], "adjustment");
            }
        }
        Op::SetRange { july, range } => {
            let from = if july { "2026-07-08" } else { "2026-06-01" };
            allow(set_average_range(pool, 1, from, range).await, &["55000"], "range");
        }
        Op::ToggleJuly => {
            if count(pool, "SELECT count(*) FROM accounting_period WHERE id = 2").await == 0 {
                create_period(pool, 2, "2026-07-08", "2026-07-31").await;
            } else {
                sqlx::query("DELETE FROM accounting_period WHERE id = 2")
                    .execute(pool)
                    .await
                    .expect("delete July");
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

async fn submit_raw(
    pool: &PgPool,
    source_id: i64,
    posted_at: &str,
    pool_id: i64,
    qty: i64,
    unit_cost: i64,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_submit_trx('inv_adjustment', $1, $2, $3::jsonb)")
        .bind(source_id)
        .bind(posted_at)
        .bind(json!([line(pool_id, "inv_adjustment_line", qty, unit_cost)]))
        .fetch_one(pool)
        .await
}

async fn quiesce(pool: &PgPool, consumer: &ledger_feed::FeedConsumer, tag: &str) {
    for _ in 0..12 {
        ingest_all(consumer).await;
        drain_recalc(pool).await;
        ingest_all(consumer).await;
        let open = count(pool, "SELECT count(*) FROM recalc_queue").await
            + count(
                pool,
                "SELECT count(*) FROM pool_settlement WHERE recost_floor_posted_at IS NOT NULL",
            )
            .await;
        if open == 0 {
            for p in POOLS {
                assert_average_settled(pool, p, tag).await;
                let again = settle_pool(pool, p).await;
                assert_eq!(again["settlements_written"], json!(0), "A2 {tag}: pool {p}");
            }
            return;
        }
    }
    panic!("{tag}: the engine does not come to rest");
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

/// Returns whether June closed.
async fn run_case(pool: &PgPool, initial: &str, stock: bool, before: &[Op], after: &[Op]) -> bool {
    reset_state(pool).await;
    let consumer = reset_feed(pool).await;
    for p in POOLS {
        seed_pool(pool, p, 1, p, "wac", "running_avg").await;
    }
    create_period(pool, 1, "2026-06-01", "2026-06-30").await;
    set_average_range(pool, 1, "-infinity", initial).await.unwrap();
    if stock {
        for p in POOLS {
            receipt_at(pool, p, 9000 + p, "2026-06-20T08:00:00+00:00", 60, 130).await;
        }
    }
    for (i, op) in before.iter().enumerate() {
        apply(pool, &consumer, i + 1, op).await;
    }
    quiesce(pool, &consumer, "A1 before the close").await;

    let mut negative = Vec::new();
    let mut unapplied = false;
    for p in POOLS {
        let june = count(
            pool,
            &format!(
                "SELECT count(*) FROM trx_line WHERE pool_id = {p} \
                    AND line_type <> 'cost_adjustment_line' AND posted_at < '2026-07-01T00:00:00Z'"
            ),
        )
        .await as usize;
        let entries = average_entries(pool, p).await;
        if entries[..june].iter().map(|e| e.qty).sum::<i64>() < 0 {
            negative.push(p);
        }
        let first = reference_average(&entries).unapplied.map(|u| u.0);
        unapplied |= entries[..june].iter().any(|e| Some(e.id) == first);
    }
    // Other activity on the cluster can move the WAL between the two calls.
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
            assert_eq!(report["closed"], json!(negative.is_empty()), "A3 {report}");
            assert!(!negative.is_empty() || !unapplied, "A3 closed over an unapplied adjustment");
            if !negative.is_empty() {
                return false;
            }
        }
        Err(e) => {
            assert!(unapplied && e.to_string().contains("UnappliedAdjustment"), "A3 {e}");
            return false;
        }
    }

    let frozen = june_costs(pool).await;
    for (i, op) in after.iter().enumerate() {
        apply(pool, &consumer, 1000 + i, op).await;
    }
    quiesce(pool, &consumer, "A1 after the close").await;
    assert_eq!(june_costs(pool).await, frozen, "A4 a closed cost changed");
    assert_eq!(count(pool, "SELECT count(*) FROM recalc_escalation").await, 0, "A4 no halt");
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn period_average_matches_an_independent_replay() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let strategy = (
        proptest::sample::select(&RANGES[..]),
        prop_oneof![4 => Just(true), 1 => Just(false)],
        proptest::collection::vec(op_strategy(), 5..=25),
        proptest::collection::vec(op_strategy(), 0..=10),
    );
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let mut closed = 0;
    for case_no in 0..cases {
        let (initial, stock, before, after) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: {initial} stock={stock} before={before:?} after={after:?}");
        closed += u32::from(run_case(&pool, initial, stock, &before, &after).await);
    }
    println!("{closed} of {cases} cases closed June");
    assert!(cases < 10 || closed > 0, "no case reached the close");
    drop_feed_slot(&pool).await;
}
