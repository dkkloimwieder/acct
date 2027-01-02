//! Property test for `ledger_submit_trx` (acct-1cer convention).
//!
//! Each case picks a random method (wac / fifo / lifo / std) and a random
//! receipt/depletion mix, replays it Rust-side, and checks the v3.2 invariants after the workload:
//!
//!   I1  every trx has ≥ 1 trx_line (one submission per op; failures roll the
//!       whole submission back, so trx count == successful ops)
//!   I2  posting amounts — the payables account has exactly the value of the
//!       receipts, a std line posts |qty| × standard cost, and a wac depletion
//!       posts its share of the pool value, value × covered qty / pool qty, plus
//!       the temporary cost of its shortage by the pool's basis, so the amounts
//!       equal an independent replay. A fifo or lifo depletion posts its whole
//!       quantity at the temporary cost
//!   I3  aggregate qty == Σ signed trx_line.qty
//!   I4  zero layer rows (these methods never materialize layers on the hot
//!       path; layers are specific's and, later, recalc's)
//!   I5  every trx_line has NULL source_trx_line_id
//!   I6  every line and every journal row has the date of its trx
//!   I7  no depletion is refused: the aggregate can go negative, and
//!       negative_pools shows exactly the short pools
//!   I8  every wac, fifo and lifo line has exactly one journal row
//!   I9  whenever the final aggregate qty > 0, unit_cost ==
//!       banker_div(value_sum, qty) — the derived-average identity, checked
//!       through the SQL banker_div itself
//!   I10 the inventory account balance == value_sum, so a wac or std pool that
//!       is empty leaves no value in the account
//!
//! A second net sends entries with several lines again (design-v3.2 §3.1):
//!
//!   I11 a repeat, also with the pools in another order, returns the first trx and
//!       writes nothing, and a copy with one change raises 23505, or 22023 if it
//!       has no line left, and writes nothing
//!
//! The random method × op mix is the class-confusion catch-net: a depletion
//! priced off the wrong basis, a missing journal row, or a lost aggregate
//! update all surface here.

mod common;

use common::*;
use ledger_core::banker_div;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::json;
use sqlx::PgPool;

const MAX_OPS: usize = 8;
const STD_COST: i64 = 50;

#[derive(Clone, Debug)]
enum Op {
    Receipt { qty: i64, value: i64 },
    Deplete { qty: i64 },
    /// Issue all the stock on hand (skipped when there is none).
    DepleteAll,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        (1i64..=50, 0i64..=4_000).prop_map(|(qty, value)| Op::Receipt { qty, value }),
        (1i64..=60).prop_map(|qty| Op::Deplete { qty }),
        Just(Op::DepleteAll),
    ]
}

fn case_strategy() -> impl Strategy<Value = (&'static str, &'static str, Vec<Op>)> {
    (
        prop_oneof![1 => Just("fifo"), 1 => Just("lifo"), 3 => Just("wac"), 1 => Just("std")],
        prop_oneof![Just("running_avg"), Just("last_purchase"), Just("standard")],
        proptest::collection::vec(op_strategy(), 1..=MAX_OPS),
    )
}

async fn run_case(pool: &PgPool, method: &str, basis: &str, ops: &[Op]) {
    reset_state(pool).await;
    let f = seed_fixture(pool, method, basis).await;
    if method == "std" || basis == "standard" {
        set_standard_cost(pool, &f, STD_COST).await;
    }

    // The last average of the pool, and its last purchase cost.
    let mut average: i64 = 0;
    let mut last_purchase: Option<i64> = None;
    let mut expected_qty: i64 = 0;
    let mut expected_value: i64 = 0;
    let mut received: i64 = 0;
    let mut expected_issues: Vec<i64> = Vec::new();
    let mut successes: i64 = 0;

    for (i, op) in ops.iter().enumerate() {
        let source_id = 1000 + i as i64;
        let op = match op {
            Op::DepleteAll if expected_qty <= 0 => continue,
            Op::DepleteAll => Op::Deplete { qty: expected_qty },
            other => other.clone(),
        };
        // A pool with stock derives its average after each entry.
        if expected_qty > 0 {
            average = banker_div(expected_value as i128, expected_qty);
        }
        match op {
            Op::DepleteAll => unreachable!("resolved above"),
            Op::Receipt { qty, value } => {
                submit(
                    pool,
                    "po_receipt",
                    source_id,
                    json!([value_line(f.pool_id, "po_receipt_line", qty, value)]),
                )
                .await
                .unwrap_or_else(|e| panic!("receipt must succeed ({method}, op {i}): {e}"));
                expected_qty += qty;
                expected_value += if method == "std" { qty * STD_COST } else { value };
                received += value;
                last_purchase = Some(banker_div(value as i128, qty));
                successes += 1;
            }
            Op::Deplete { qty } => {
                let res = submit(
                    pool,
                    "inv_adjustment",
                    source_id,
                    json!([line(f.pool_id, "inv_adjustment_line", -qty, 0)]),
                )
                .await;
                res.unwrap_or_else(|e| panic!("depletion must succeed ({method}, op {i}): {e}"));
                let covered = match method {
                    "fifo" | "lifo" => 0,
                    _ => qty.min(expected_qty).max(0),
                };
                let share = match covered {
                    0 => 0,
                    n => banker_div(expected_value as i128 * n as i128, expected_qty).max(0),
                };
                let temporary = match (method, basis) {
                    ("std", _) | (_, "standard") => STD_COST,
                    (_, "last_purchase") => last_purchase.unwrap_or(average).max(0),
                    _ => average.max(0),
                };
                let amount = share + (qty - covered) * temporary;
                expected_issues.push(amount);
                expected_value -= amount;
                expected_qty -= qty;
                successes += 1;
            }
        }
    }

    // I1 — trx count == successes, every trx has a line.
    assert_eq!(count(pool, "SELECT count(*) FROM trx").await, successes, "I1 trx count");
    assert_eq!(
        count(pool, "SELECT count(*) FROM trx t WHERE NOT EXISTS \
                     (SELECT 1 FROM trx_line l WHERE l.trx_id = t.id)")
        .await,
        0,
        "I1 no orphan trx"
    );

    // I3 — aggregate qty is the signed line sum (and the tracked expectation).
    let agg = aggregate(pool, f.pool_id).await;
    let signed_sum =
        count(pool, "SELECT COALESCE(SUM(qty), 0)::bigint FROM trx_line").await;
    let agg_qty = agg.map(|(q, _, _)| q).unwrap_or(0);
    assert_eq!(agg_qty, signed_sum, "I3 aggregate == signed line sum");
    assert_eq!(agg_qty, expected_qty, "I3 aggregate == tracked expectation");
    if method != "std" && basis == "running_avg" {
        if expected_qty > 0 {
            average = banker_div(expected_value as i128, expected_qty);
        }
        assert_eq!(agg.map_or(0, |(_, c, _)| c), average, "I3 last average");
    }

    // I7 / I8 — the shortage is visible, and every line has its journal row.
    let short: Vec<(i64, i64)> = sqlx::query_as("SELECT pool_id, qty FROM negative_pools")
        .fetch_all(pool)
        .await
        .unwrap();
    let expected_short = if agg_qty < 0 { vec![(f.pool_id, agg_qty)] } else { vec![] };
    assert_eq!(short, expected_short, "I7 negative_pools");
    if method != "std" {
        let rows = "SELECT count(*) FROM trx_line l WHERE (SELECT count(*) FROM posting_line p \
                                                            WHERE p.trx_line_id = l.id) <> 1";
        assert_eq!(count(pool, rows).await, 0, "I8 one journal row per line ({method})");
    }

    // I2 — the receipts and the issues post their exact values.
    let payable: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(CASE WHEN credit_account = $1 THEN amount \
                                  WHEN debit_account = $1 THEN -amount END), 0)::bigint \
           FROM posting_line",
    )
    .bind(AP_ACCT)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(payable, received, "I2 receipts ({method})");
    let issues: Vec<i64> = sqlx::query_scalar(
        "SELECT amount FROM posting_line WHERE event_type = 'inventory_depletion' ORDER BY id",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(issues, expected_issues, "I2 issue amounts ({method})");

    // I10 — the journal and the pool agree on the value.
    let value_sum = agg.map(|(_, _, v)| v).unwrap_or(0);
    assert_eq!(value_sum, expected_value, "I10 value_sum == replay ({method})");
    assert_eq!(inventory_balance(pool).await, value_sum, "I10 account == value_sum ({method})");

    // I4 / I5 — no layers, no specific linkage.
    assert_eq!(
        count(pool, "SELECT count(*) FROM pool_state WHERE layer_id > 0").await,
        0,
        "I4 no layer rows"
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM trx_line WHERE source_trx_line_id IS NOT NULL").await,
        0,
        "I5 no source linkage"
    );

    // I6 — the D1 denorm.
    assert_eq!(
        count(
            pool,
            "SELECT count(*) FROM trx_line l JOIN trx t ON t.id = l.trx_id \
               JOIN posting_line p ON p.trx_line_id = l.id \
              WHERE (l.posted_at, p.posted_at) IS DISTINCT FROM (t.posted_at, t.posted_at)"
        )
        .await,
        0,
        "I6 dates"
    );

    // I9 — derived-average identity whenever the pool ends positive.
    assert_eq!(
        count(
            pool,
            "SELECT count(*) FROM pool_state \
              WHERE layer_id = 0 AND qty > 0 \
                AND unit_cost <> banker_div(value_sum::numeric, qty)"
        )
        .await,
        0,
        "I9 unit_cost == banker_div(value_sum, qty)"
    );
}

const METHODS: [&str; 4] = ["wac", "fifo", "lifo", "std"];

/// One line: pool index, quantity, value and source id.
type Line = (usize, i64, i64, i64);

fn payload(lines: &[Line]) -> serde_json::Value {
    lines
        .iter()
        .map(|&(p, qty, value, source)| {
            let mut l = value_line(p as i64 + 1, "inv_adjustment_line", qty, value);
            l["source_id"] = json!(source);
            l
        })
        .collect()
}

/// Entries, each with the field that its changed copy changes.
fn repeat_strategy() -> impl Strategy<Value = Vec<(Vec<Line>, prop::sample::Index, u8)>> {
    let qty = prop_oneof![1i64..=9, -9i64..=-1];
    let lines = prop::collection::vec((0..METHODS.len(), qty, 0i64..=99, 1i64..=3), 1..=5);
    prop::collection::vec((lines, any::<prop::sample::Index>(), 0u8..5), 1..=5)
}

/// I11. Every entry goes in first, so later entries stand between the two copies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_repeat_posts_once() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = repeat_strategy();

    for case_no in 0..cases {
        let entries = strategy.new_tree(&mut runner).expect("generate case").current();
        println!("repeat case {case_no}: {entries:?}");
        reset_state(&pool).await;
        seed_method_pools(&pool, &METHODS).await;
        let mut first = Vec::new();
        for (i, (lines, _, _)) in entries.iter().enumerate() {
            let sent = submit(&pool, "inv_adjustment", i as i64, payload(lines)).await;
            first.push(sent.expect("first copy"));
        }

        let before = ledger_rows(&pool).await;
        for (i, (lines, which, field)) in entries.iter().enumerate() {
            let mut by_pool = lines.clone();
            by_pool.sort_by_key(|l| std::cmp::Reverse(l.0));
            for copy in [lines, &by_pool] {
                let sent = submit(&pool, "inv_adjustment", i as i64, payload(copy)).await;
                assert_eq!(sent.expect("I11 repeat"), first[i], "I11 entry {i}");
            }

            let mut changed = lines.clone();
            let at = which.index(changed.len());
            let line = &mut changed[at];
            match field {
                0 => line.0 = (line.0 + 1) % METHODS.len(),
                1 => line.1 += line.1.signum(),
                // An issue has no value, so change its direction.
                2 if line.1 < 0 => line.1 = -line.1,
                2 => line.2 += 1,
                3 => line.3 += 1,
                _ => drop(changed.remove(at)),
            }
            let err = submit(&pool, "inv_adjustment", i as i64, payload(&changed))
                .await
                .expect_err("I11 changed copy");
            // A copy that lost its only line is an empty entry (design-v3.2 §3.5).
            let code = if changed.is_empty() { "22023" } else { "23505" };
            assert_eq!(sqlstate(&err), code, "I11 entry {i}: {err}");
        }
        assert_eq!(ledger_rows(&pool).await, before, "I11 nothing written");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn invariants_hold_across_random_submissions() {
    let cases: u32 = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);

    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let strategy = case_strategy();

    for case_no in 0..cases {
        let (method, basis, ops) =
            strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: method={method} basis={basis} ops={ops:?}");
        run_case(&pool, method, basis, &ops).await;
    }
}
