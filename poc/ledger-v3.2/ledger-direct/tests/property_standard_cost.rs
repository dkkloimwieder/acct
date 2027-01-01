//! Property net for changes of the standard cost (design-v3.2 §5.1e).
//!
//! Each case has one item at three locations, dates from 2026-06-26 to
//! 2026-07-10, and a June period. In a random order it enters receipts, issues,
//! shipments, arrivals and changes of the standard cost, with any date. The test
//! keeps its own record of the accepted entries and changes.
//!
//!   S1  every account has the same balance on every day as a replay of that
//!       record, in the order of the dates, with the final standard costs
//!   S2  every pool holds its quantity at the newest standard cost
//!   S3  June closes, unless a pool is negative at its end, and later entries and
//!       changes never move a June balance
//!   S4  a repeated change posts nothing

mod common;

use common::*;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use serde_json::json;
use sqlx::PgPool;
use std::collections::BTreeMap;

const LOCATIONS: [i64; 3] = [1, 2, 3];
/// The day index of 2026-07-01. Day 0 is 2026-06-26.
const JULY: u32 = 5;

const REVAL_ACCT: i64 = 500;
const TRANSIT_ACCT: i64 = 600;
const COGS_ACCT: i64 = 700;

/// The inventory account of a location.
fn inventory(location: i64) -> i64 {
    100 + location
}

#[derive(Clone, Debug)]
enum Op {
    Receipt { at: i64, day: u32, qty: i64, value: i64 },
    Issue { at: i64, day: u32, percent: i64 },
    Ship { at: i64, day: u32, percent: i64 },
    /// Receive a part of an open shipment, some days later.
    Arrive { pick: usize, at: i64, later: u32, percent: i64 },
    /// A new standard cost from the first moment of a day.
    Change { at: i64, day: u32, unit_cost: i64 },
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let at = proptest::sample::select(&LOCATIONS[..]);
    let percent = prop_oneof![Just(100i64), 1i64..=100];
    // More than 100 takes the stock below zero.
    let out = prop_oneof![4 => percent.clone(), 1 => 101i64..=160];
    prop_oneof![
        4 => (at.clone(), 0u32..15, 1i64..=40, 0i64..=9_000)
            .prop_map(|(at, day, qty, value)| Op::Receipt { at, day, qty, value }),
        3 => (at.clone(), 0u32..15, out.clone())
            .prop_map(|(at, day, percent)| Op::Issue { at, day, percent }),
        3 => (at.clone(), 0u32..15, out)
            .prop_map(|(at, day, percent)| Op::Ship { at, day, percent }),
        4 => (any::<usize>(), at.clone(), 0u32..4, percent)
            .prop_map(|(pick, at, later, percent)| Op::Arrive { pick, at, later, percent }),
        4 => (at, 0u32..15, 0i64..=300).prop_map(|(at, day, unit_cost)| Op::Change { at, day, unit_cost }),
    ]
}

/// A time of a day. An entry of operation 0 is at the first moment, which is also
/// the start of a change.
fn stamp(day: u32, op: usize) -> String {
    let (month, date) = if day < JULY { (6, 26 + day) } else { (7, day - 4) };
    format!("2026-{month:02}-{date:02}T{:02}:{:02}:00+00:00", op / 60 % 24, op % 60)
}

#[derive(Clone, Copy)]
enum Kind {
    Receipt { value: i64 },
    Issue,
    Ship,
    /// The index of the shipment in the record.
    Arrive { shipment: usize },
}

struct Entry {
    kind: Kind,
    at: i64,
    day: u32,
    qty: i64,
    line: i64,
    open: i64,
}

#[derive(Default)]
struct Record {
    entries: Vec<Entry>,
    /// The standard costs in the order of the calls: location, first day, cost.
    /// The first cost of a location has no first day.
    costs: Vec<(i64, Option<u32>, i64)>,
}

impl Record {
    fn stock(&self, at: i64) -> i64 {
        self.entries.iter().filter(|e| e.at == at).map(|e| e.qty).sum()
    }

    /// The last call wins among the latest starts up to this day.
    fn cost(&self, at: i64, day: u32) -> i64 {
        let valid = self.costs.iter().enumerate();
        let valid = valid.filter(|(_, c)| c.0 == at && c.1.is_none_or(|start| start <= day));
        valid.max_by_key(|(i, c)| (c.1.map_or(-1, i64::from), *i)).expect("a first cost").1 .2
    }

    /// The balance of each account at the end of each day, from the definition of
    /// standard cost: entries have the cost of their date, and each day starts with
    /// the revaluation of the stock.
    fn balances(&self) -> BTreeMap<(i64, u32), i64> {
        let mut moved: BTreeMap<(i64, u32), i64> = BTreeMap::new();
        let mut post = |account: i64, day: u32, debit: i64| {
            *moved.entry((account, day)).or_default() += debit;
        };
        for at in LOCATIONS {
            let mut stock = 0;
            for day in 0..20 {
                if day > 0 {
                    let change = stock * (self.cost(at, day) - self.cost(at, day - 1));
                    post(inventory(at), day, change);
                    post(REVAL_ACCT, day, -change);
                }
                for e in self.entries.iter().filter(|e| e.at == at && e.day == day) {
                    stock += e.qty;
                    let value = e.qty * self.cost(at, day);
                    post(inventory(at), day, value);
                    match e.kind {
                        Kind::Issue => post(COGS_ACCT, day, -value),
                        Kind::Ship => post(TRANSIT_ACCT, day, -value),
                        Kind::Receipt { value: paid } => {
                            post(AP_ACCT, day, -paid);
                            post(VAR_ACCT, day, paid - value);
                        }
                        Kind::Arrive { shipment } => {
                            let sent = &self.entries[shipment];
                            let arrived = e.qty * self.cost(sent.at, sent.day);
                            post(TRANSIT_ACCT, day, -arrived);
                            post(VAR_ACCT, day, arrived - value);
                        }
                    }
                }
            }
        }
        running(moved)
    }
}

/// Daily movements to daily balances, for every account and day.
fn running(moved: BTreeMap<(i64, u32), i64>) -> BTreeMap<(i64, u32), i64> {
    let mut out = BTreeMap::new();
    let shared = [AP_ACCT, VAR_ACCT, REVAL_ACCT, TRANSIT_ACCT, COGS_ACCT];
    for account in LOCATIONS.map(inventory).into_iter().chain(shared) {
        let mut balance = 0;
        for day in 0..20 {
            balance += moved.get(&(account, day)).copied().unwrap_or(0);
            out.insert((account, day), balance);
        }
    }
    out
}

async fn posted_balances(pool: &PgPool) -> BTreeMap<(i64, u32), i64> {
    let rows: Vec<(i64, i32, i64)> = sqlx::query_as(
        "SELECT account, (posted_at AT TIME ZONE 'UTC')::date - DATE '2026-06-26', sum(debit)::bigint \
           FROM (SELECT debit_account AS account, posted_at, amount AS debit FROM posting_line \
                 UNION ALL \
                 SELECT credit_account, posted_at, -amount FROM posting_line) g \
          GROUP BY 1, 2",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    running(rows.into_iter().map(|(a, day, v)| ((a, u32::try_from(day).unwrap()), v)).collect())
}

/// Apply one operation, and record it if the ledger accepts it. Before the close,
/// the ledger accepts everything. After it, it rejects exactly the June dates.
async fn apply(pool: &PgPool, record: &mut Record, closed: bool, op_no: usize, op: &Op) {
    let id = op_no as i64;
    let (kind, at, day, qty) = match *op {
        Op::Change { at, day, unit_cost } => {
            let res = change_standard_cost(pool, 1, at, unit_cost, &stamp(day, 0)).await;
            match res {
                Ok(_) => record.costs.push((at, Some(day), unit_cost)),
                Err(ref e) => assert_eq!(sqlstate(e), "55000", "{op:?}: {e}"),
            }
            assert_eq!(res.is_err(), closed && day < JULY, "S3 {op:?}");
            return;
        }
        Op::Receipt { at, day, qty, value } => (Kind::Receipt { value }, at, day, qty),
        Op::Issue { at, day, percent } | Op::Ship { at, day, percent } => {
            let stock = record.stock(at);
            let qty = if stock > 0 { stock * percent / 100 } else { (percent - 90).max(0) };
            if qty == 0 {
                return;
            }
            (if matches!(op, Op::Issue { .. }) { Kind::Issue } else { Kind::Ship }, at, day, -qty)
        }
        Op::Arrive { pick, at, later, percent } => {
            let open: Vec<usize> = (0..record.entries.len())
                .filter(|&i| record.entries[i].open > 0 && record.entries[i].at != at)
                .collect();
            if open.is_empty() {
                return;
            }
            let shipment = open[pick % open.len()];
            let s = &record.entries[shipment];
            (Kind::Arrive { shipment }, at, s.day + later, (s.open * percent / 100).max(1))
        }
    };
    // Every fourth entry is at the first moment of its day. An arrival never is,
    // because it is not before its shipment.
    let time = if op_no.is_multiple_of(4) && !matches!(kind, Kind::Arrive { .. }) { 0 } else { op_no };
    let when = stamp(day, time);
    let res = match kind {
        Kind::Receipt { value } => {
            let line = value_line(at, "po_receipt_line", qty, value);
            submit_line(pool, "po_receipt", id, &when, line).await
        }
        Kind::Issue => {
            submit_line(pool, "inv_adjustment", id, &when, line(at, "inv_adjustment_line", qty, 0)).await
        }
        Kind::Ship => ship_at(pool, at, id, &when, -qty).await,
        Kind::Arrive { shipment } => {
            arrive_at(pool, at, id, &when, record.entries[shipment].line, qty).await
        }
    };
    assert_eq!(res.is_err(), closed && day < JULY, "S3 {op:?}: {res:?}");
    match res {
        Ok(line) => {
            if let Kind::Arrive { shipment } = kind {
                record.entries[shipment].open -= qty;
            }
            let open = if matches!(kind, Kind::Ship) { -qty } else { 0 };
            record.entries.push(Entry { kind, at, day, qty, line, open });
        }
        Err(e) => assert_eq!(sqlstate(&e), "55000", "{op:?}: {e}"),
    }
}

async fn compare(pool: &PgPool, record: &Record, tag: &str) -> BTreeMap<(i64, u32), i64> {
    let (posted, expected) = (posted_balances(pool).await, record.balances());
    for (key, value) in &expected {
        assert_eq!(posted[key], *value, "S1 {tag}: account and day {key:?}");
    }
    for at in LOCATIONS {
        let (qty, cost) = (record.stock(at), record.cost(at, 19));
        let (q, c, v) = aggregate(pool, at).await.unwrap_or((0, cost, 0));
        assert_eq!((q, c, v), (qty, cost, qty * cost), "S2 {tag}: location {at}");
    }
    assert_eq!(misdated_corrections(pool).await, 0, "S1 {tag}");
    posted
}

#[derive(Default, Debug)]
struct Seen {
    closed: u32,
    /// Changes that corrected an entry, and entries that came after a change.
    corrections: i64,
    late_entries: i64,
}

async fn run_case(pool: &PgPool, before: &[Op], after: &[Op], seen: &mut Seen) {
    reset_state(pool).await;
    set_feed_required(pool, false).await;
    let mut record = Record::default();
    for at in LOCATIONS {
        let f = seed_pool(pool, at, 1, at, "std", "running_avg").await;
        set_standard_cost(pool, &f, 90 + 10 * at).await;
        record.costs.push((at, None, 90 + 10 * at));
    }
    sqlx::query(
        "INSERT INTO account (id, code, name, type) \
         SELECT i, 'A' || i, 'A' || i, 'asset' FROM unnest(ARRAY[101, 102, 103, 500, 600, 700]) i",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE posting_account_map SET receipt_debit = 100 + location_id, \
                transfer_debit = 100 + location_id, adjustment_debit = 100 + location_id, \
                revaluation_debit = 100 + location_id, revaluation_credit = 500, \
                transfer_credit = 600, adjustment_credit = 700",
    )
    .execute(pool)
    .await
    .unwrap();
    create_period(pool, 1, "2026-06-01", "2026-06-30").await;

    for (i, op) in before.iter().enumerate() {
        apply(pool, &mut record, false, i + 1, op).await;
    }
    compare(pool, &record, "before the close").await;

    let june = |at: i64| record.entries.iter().filter(move |e| e.at == at && e.day < JULY);
    let negative = LOCATIONS.iter().any(|&at| june(at).map(|e| e.qty).sum::<i64>() < 0);
    let report = close_period(pool, 1, "prop", true).await;
    assert_eq!(report["closed"], json!(!negative), "S3 {report}");
    let frozen = posted_balances(pool).await;
    for (i, op) in after.iter().enumerate() {
        apply(pool, &mut record, !negative, 501 + i, op).await;
    }
    let end = compare(pool, &record, "at the end").await;
    if !negative {
        seen.closed += 1;
        for (key, value) in frozen.iter().filter(|(k, _)| k.1 < JULY) {
            assert_eq!(end[key], *value, "S3 June moved: account and day {key:?}");
        }
    }

    if let Some(&(at, Some(day), unit_cost)) = record.costs.last() {
        if negative || day >= JULY {
            let size = "SELECT count(*) FROM posting_line";
            let before = count(pool, size).await;
            change_standard_cost(pool, 1, at, unit_cost, &stamp(day, 0)).await.unwrap();
            assert_eq!(count(pool, size).await, before, "S4");
        }
    }
    let lines = "SELECT count(*) FROM posting_line g JOIN trx_line t ON t.id = g.trx_line_id WHERE ";
    seen.corrections += count(pool, &format!("{lines} g.event_type = 'cost_adjustment'")).await;
    seen.late_entries += count(
        pool,
        &format!("{lines} g.event_type = 'revaluation' AND t.line_type <> 'revaluation_line'"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn standard_costs_match_an_independent_replay() {
    let cases: u32 =
        std::env::var("PROPTEST_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(100);
    let strategy = (
        proptest::collection::vec(op_strategy(), 5..=35),
        proptest::collection::vec(op_strategy(), 0..=15),
    );
    let pool = connect_pool().await;
    let mut runner = TestRunner::default();
    let mut seen = Seen::default();
    for case_no in 0..cases {
        let (before, after) = strategy.new_tree(&mut runner).expect("generate case").current();
        println!("case {case_no}: before={before:?} after={after:?}");
        run_case(&pool, &before, &after, &mut seen).await;
    }
    println!("{cases} cases: {seen:?}");
    assert!(
        cases < 10 || (seen.closed > 0 && seen.corrections > 0 && seen.late_entries > 0),
        "{seen:?}"
    );
}
