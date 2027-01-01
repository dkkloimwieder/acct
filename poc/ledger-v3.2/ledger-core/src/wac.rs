//! WAC method — running-average aggregate (design-v3.1 §3.1).
//!
//! pool_state has exactly one row per pool at `layer_id = 0` carrying total
//! `qty`, the cumulative book value `value_sum`, and the running-average
//! `unit_cost` derived from them as `banker_div(value_sum, qty)`. Receipts
//! accumulate `value_sum += qty × unit_cost` exactly (i128 product, no
//! intermediate rounding); the average is a rounded view of `value_sum`, not an
//! independent accumulator, so a receipts-only pool's final unit_cost is exactly
//! `banker_div(Σ qty×cost, Σ qty)` and order-independent (§3.0/§3.1).
//!
//! An issue takes its share of the book value, `value_sum × issue qty / pool
//! qty`, rounded once (design-v3.2 §3.3). It never multiplies the rounded
//! average by the quantity, so the issue that empties the pool takes exactly
//! the value that is left.
//!
//! The hot path applies this in arrival order, so its amounts are estimates.
//! [`average_fold`] applies the same rule in business order for the recalc
//! engine, and its amounts are final.

use std::collections::VecDeque;

use chrono::{DateTime, Utc};

use crate::error::LedgerError;
use crate::method::PoolMethod;
use crate::numeric::banker_div;
use crate::plan::{
    PlanResult, PoolStateMutation, PostingEventType, PostingLineRequest, TrxLineOutput,
    TrxLineRequest,
};
use crate::snapshot::Snapshot;
use crate::strict::DepletionCosting;

/// The stock of an average cost pool at one position in its stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AverageStock {
    pub qty: i64,
    pub value: i128,
}

/// One entry of an average cost pool, for [`average_fold`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AverageEvent<'a> {
    pub trx_line_id: i64,
    /// Signed: positive = receipt, negative = issue, 0 = value adjustment.
    pub qty: i64,
    /// An issue's observed cost. 0 on other entries.
    pub unit_cost: i64,
    /// The total value of a receipt, or the value that an adjustment adds. 0 on
    /// an issue.
    pub value: i128,
    /// The start of the range that shares one average. `None` = the moving
    /// weighted average, where each entry is a range of its own.
    pub range: Option<&'a str>,
}

/// Where the next pass can start, if no entry arrives below the frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume<'a> {
    /// After the last entry, with the final stock.
    Frontier,
    /// At the start of the last range, with the stock that it opened with. A
    /// later entry of that range changes every issue in it.
    Range(&'a str, AverageStock),
    /// At the start of the stream: the last range opened with a shortage or an
    /// unapplied adjustment, which a stock cannot express.
    Opening,
}

/// Adjustments that the engine cannot give to any stock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unapplied {
    /// The earliest one.
    pub trx_line_id: i64,
    pub value: i128,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AverageFold<'a> {
    pub costings: Vec<DepletionCosting>,
    pub stock: AverageStock,
    pub resume: Resume<'a>,
    pub unapplied: Option<Unapplied>,
}

/// Cost a pool's stream at a weighted average. `events` MUST arrive in business
/// order `(posted_at, id)`, as for `strict_fold`.
///
/// The stream is a sequence of ranges. In a range, the receipts and the value
/// adjustments enter the stock first. Each issue then takes its share of the
/// stock's value, and the issue that empties the stock takes all of it. So all
/// issues of a range get one average. With the moving weighted average each
/// entry is its own range, and an issue gets the average at its own time.
///
/// If the issues of a range need more than the stock, the rest is a shortage at
/// the issue's observed cost. Every receipt of a later range fills open
/// shortages first, oldest issue first, and only the remainder enters the
/// stock.
///
/// The adjustments of a range are not applied if the range has no quantity, or
/// if they make its value negative. They stay in `unapplied`.
///
/// The value of the receipts and adjustments equals the value of the issues plus
/// the stock plus the unapplied value, less the open shortages.
///
/// `opening` cannot express a shortage or an unapplied adjustment. If a pool has
/// one at its checkpoint, fold the whole stream from an empty opening.
pub fn average_fold<'a>(opening: AverageStock, events: &[AverageEvent<'a>]) -> AverageFold<'a> {
    let mut stock = opening;
    let mut costings: Vec<DepletionCosting> = Vec::new();
    // Indexes into `costings` with `uncovered_qty > 0`, oldest first.
    let mut short: VecDeque<usize> = VecDeque::new();
    let mut unapplied: Option<Unapplied> = None;
    let mut resume = Resume::Frontier;

    for range in events.chunk_by(|a, b| a.range.is_some() && a.range == b.range) {
        resume = match range[0].range {
            None => Resume::Frontier,
            Some(_) if !short.is_empty() || unapplied.is_some() => Resume::Opening,
            Some(start) => Resume::Range(start, stock),
        };

        for ev in range.iter().filter(|ev| ev.qty > 0) {
            let mut available = ev.qty;
            let mut value = ev.value;
            while available > 0 {
                let Some(&idx) = short.front() else { break };
                let c = &mut costings[idx];
                let take = available.min(c.uncovered_qty);
                let share = banker_div(value * take as i128, available) as i128;
                c.authoritative_value += share;
                c.uncovered_qty -= take;
                value -= share;
                available -= take;
                if c.uncovered_qty == 0 {
                    short.pop_front();
                }
            }
            stock.qty += available;
            stock.value += value;
        }

        let adjustments = || range.iter().filter(|ev| ev.qty == 0);
        if let Some(first) = adjustments().next() {
            let value: i128 = adjustments().map(|ev| ev.value).sum();
            let applies = first.range.is_some() && stock.qty > 0 && stock.value + value >= 0;
            if applies {
                stock.value += value;
            } else if value != 0 {
                unapplied
                    .get_or_insert(Unapplied { trx_line_id: first.trx_line_id, value: 0 })
                    .value += value;
            }
        }

        for ev in range.iter().filter(|ev| ev.qty < 0) {
            let qty = ev.qty.unsigned_abs() as i64;
            let take = qty.min(stock.qty);
            let share = if take == 0 {
                0
            } else {
                banker_div(stock.value * take as i128, stock.qty) as i128
            };
            stock.qty -= take;
            stock.value -= share;
            if take < qty {
                short.push_back(costings.len());
            }
            costings.push(DepletionCosting {
                depletion_trx_line_id: ev.trx_line_id,
                qty,
                observed_unit_cost: ev.unit_cost,
                authoritative_unit_cost: ev.unit_cost,
                authoritative_value: share,
                uncovered_qty: qty - take,
                draws: Vec::new(),
            });
        }
    }

    for c in &mut costings {
        c.authoritative_value += c.uncovered_qty as i128 * c.observed_unit_cost as i128;
        c.authoritative_unit_cost = banker_div(c.authoritative_value, c.qty);
    }
    AverageFold { costings, stock, resume, unapplied }
}

pub(crate) fn apply_wac(
    snapshot: &mut Snapshot,
    line: &TrxLineRequest,
    result: &mut PlanResult,
    posted_at: DateTime<Utc>,
) -> Result<(), LedgerError> {
    expect_method(snapshot, line.pool_id, PoolMethod::Wac)?;
    match line.qty.cmp(&0) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Greater => aggregate_receipt(snapshot, line, result, posted_at),
        std::cmp::Ordering::Less => aggregate_deplete(snapshot, line, result, posted_at),
    }
}

/// Defensive method check; the dispatcher already routed here, but a buggy
/// dispatcher should fail loud rather than corrupt state.
pub(crate) fn expect_method(
    snapshot: &Snapshot,
    pool_id: i64,
    expected: PoolMethod,
) -> Result<(), LedgerError> {
    let got = snapshot
        .method_of
        .get(&pool_id)
        .copied()
        .ok_or(LedgerError::UnknownPool(pool_id))?;
    if got != expected {
        return Err(LedgerError::MethodMismatch { pool_id, expected, got });
    }
    Ok(())
}

/// Running-average receipt on the aggregate row (§3.1). `line.qty > 0` assumed
/// (caller dispatched on sign).
pub(crate) fn aggregate_receipt(
    snapshot: &mut Snapshot,
    line: &TrxLineRequest,
    result: &mut PlanResult,
    posted_at: DateTime<Utc>,
) -> Result<(), LedgerError> {
    // Receipt direction: debit inventory, credit contra — the stored pair as-is.
    let (debit_account, credit_account) =
        snapshot.resolve_posting_accounts(line.pool_id)?.pair_for(line.line_type);

    let (old_qty, old_unit_cost, old_value_sum, _existed) = snapshot.read_aggregate(line.pool_id);

    let new_qty = old_qty
        .checked_add(line.qty)
        .ok_or_else(|| overflow(format!("receipt qty on pool {}", line.pool_id)))?;

    // value_sum accumulates the EXACT book value (§3.0): old book value plus this
    // receipt's qty*cost. The i128 cast is mandatory — i64*i64 overflows here. The
    // running-average unit_cost is then DERIVED from the exact value_sum, never
    // re-rounded off the prior (already-rounded) average — so a receipts-only pool
    // lands unit_cost == banker_div(Σ qty*cost, Σ qty), exact and order-independent.
    let new_value_sum_i128: i128 =
        (old_value_sum as i128) + (line.qty as i128) * (line.unit_cost as i128);
    let new_value_sum: i64 = new_value_sum_i128
        .try_into()
        .map_err(|_| overflow(format!("receipt value_sum on pool {}", line.pool_id)))?;
    // new_qty == 0 guard: defensive against a degenerate qty=0 receipt against an
    // empty pool, which would divide by zero (§3.1). Preserve old_unit_cost.
    let new_unit_cost =
        if new_qty > 0 { banker_div(new_value_sum_i128, new_qty) } else { old_unit_cost };

    let trx_line_idx = result.trx_lines.len();
    result.trx_lines.push(TrxLineOutput {
        pool_id: line.pool_id,
        qty: line.qty,
        unit_cost: line.unit_cost, // receipts record the actual asserted cost
        source_trx_line_id: None,
        line_type: line.line_type,
        source_id: line.source_id,
        shipment_line_id: line.shipment_line_id,
    });

    result.pool_state_mutations.push(PoolStateMutation::UpsertAggregate {
        pool_id: line.pool_id,
        qty: new_qty,
        unit_cost: new_unit_cost,
        value_sum: new_value_sum,
    });
    snapshot.put_aggregate(line.pool_id, new_qty, new_unit_cost, new_value_sum);

    let amount = (line.qty as i128 * line.unit_cost as i128)
        .try_into()
        .map_err(|_| overflow(format!("receipt amount on pool {}", line.pool_id)))?;
    result.posting_lines.push(PostingLineRequest {
        trx_line_idx,
        event_type: PostingEventType::InventoryReceipt,
        amount,
        debit_account,
        credit_account,
        posted_at,
    });
    Ok(())
}

/// Aggregate depletion at the share of value (design-v3.2 §3.3). `line.qty < 0`
/// assumed. The line records the rounded running average for display; the
/// posting amount is the cost.
pub(crate) fn aggregate_deplete(
    snapshot: &mut Snapshot,
    line: &TrxLineRequest,
    result: &mut PlanResult,
    posted_at: DateTime<Utc>,
) -> Result<(), LedgerError> {
    // Depletion direction: swap the receipt-direction pair (debit contra, credit
    // inventory).
    let (rcv_debit, rcv_credit) =
        snapshot.resolve_posting_accounts(line.pool_id)?.pair_for(line.line_type);
    let (debit_account, credit_account) = (rcv_credit, rcv_debit);

    let qty_to_deplete = line
        .qty
        .checked_abs()
        .ok_or_else(|| overflow(format!("deplete qty.abs() on pool {}", line.pool_id)))?;

    let (current_qty, current_unit_cost, current_value_sum, _existed) =
        snapshot.read_aggregate(line.pool_id);
    if current_qty < qty_to_deplete {
        return Err(LedgerError::InsufficientInventory {
            pool_id: line.pool_id,
            requested: qty_to_deplete,
            available: current_qty,
        });
    }
    let new_qty = current_qty - qty_to_deplete;

    let trx_line_idx = result.trx_lines.len();
    result.trx_lines.push(TrxLineOutput {
        pool_id: line.pool_id,
        qty: line.qty,
        unit_cost: current_unit_cost.max(0),
        source_trx_line_id: None,
        line_type: line.line_type,
        source_id: line.source_id,
        shipment_line_id: line.shipment_line_id,
    });

    // The gate above gives 0 < qty_to_deplete <= current_qty, so the share is
    // at most value_sum, and the last issue takes all of it. value_sum is
    // negative only while the engine has corrected an issue and not yet a later
    // one. No issue can cost less than zero, so the estimate stops at zero.
    let amount =
        banker_div(current_value_sum as i128 * qty_to_deplete as i128, current_qty).max(0);
    let new_value_sum = current_value_sum - amount;
    let new_unit_cost =
        if new_qty > 0 { banker_div(new_value_sum as i128, new_qty) } else { current_unit_cost };

    result.pool_state_mutations.push(PoolStateMutation::UpsertAggregate {
        pool_id: line.pool_id,
        qty: new_qty,
        unit_cost: new_unit_cost,
        value_sum: new_value_sum,
    });
    snapshot.put_aggregate(line.pool_id, new_qty, new_unit_cost, new_value_sum);

    result.posting_lines.push(PostingLineRequest {
        trx_line_idx,
        event_type: PostingEventType::InventoryDepletion,
        amount,
        debit_account,
        credit_account,
        posted_at,
    });
    Ok(())
}

fn overflow(detail: String) -> LedgerError {
    LedgerError::Overflow { detail }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strict::open_shortage;

    fn ev(id: i64, qty: i64, unit_cost: i64) -> AverageEvent<'static> {
        let (unit_cost, value) =
            if qty > 0 { (0, qty as i128 * unit_cost as i128) } else { (unit_cost, 0) };
        AverageEvent { trx_line_id: id, qty, unit_cost, value, range: None }
    }

    fn adjust(id: i64, value: i128) -> AverageEvent<'static> {
        AverageEvent { trx_line_id: id, qty: 0, unit_cost: 0, value, range: None }
    }

    /// The events, all in one range.
    fn in_range<'a>(start: &'a str, events: &[AverageEvent<'a>]) -> Vec<AverageEvent<'a>> {
        events.iter().map(|e| AverageEvent { range: Some(start), ..*e }).collect()
    }

    fn fold<'a>(events: &[AverageEvent<'a>]) -> AverageFold<'a> {
        average_fold(AverageStock::default(), events)
    }

    fn values(costings: &[DepletionCosting]) -> Vec<i128> {
        costings.iter().map(|c| c.authoritative_value).collect()
    }

    /// 10@200 dated before 10@100 and an issue of 5: the issue costs 750.
    #[test]
    fn a_backdated_receipt_changes_the_later_issue() {
        let f = fold(&[ev(3, 10, 200), ev(1, 10, 100), ev(2, -5, 100)]);
        assert_eq!(values(&f.costings), vec![750]);
        assert_eq!(f.stock, AverageStock { qty: 15, value: 2250 });
    }

    /// Moving: an issue never changes because of a receipt that is dated after
    /// it. Period: it does, if the two share a range.
    #[test]
    fn a_later_receipt_changes_an_earlier_issue_only_in_its_range() {
        let events = [ev(1, 10, 100), ev(2, -5, 0), ev(3, 10, 200)];
        let f = fold(&events);
        assert_eq!(values(&f.costings), vec![500]);
        assert_eq!(f.stock, AverageStock { qty: 15, value: 2500 });
        assert_eq!(f.resume, Resume::Frontier);

        let f = fold(&in_range("a", &events));
        assert_eq!(values(&f.costings), vec![750]);
        assert_eq!(f.stock, AverageStock { qty: 15, value: 2250 });
        assert_eq!(f.resume, Resume::Range("a", AverageStock::default()));
    }

    #[test]
    fn the_opening_stock_is_part_of_the_range_average() {
        let mut events = in_range("a", &[ev(1, 10, 100)]);
        events.extend(in_range("b", &[ev(2, -5, 0), ev(3, 10, 400)]));
        // (1,000 + 4,000) / 20 = 250.
        let f = fold(&events);
        assert_eq!(values(&f.costings), vec![1250]);
        assert_eq!(f.stock, AverageStock { qty: 15, value: 3750 });
        assert_eq!(f.resume, Resume::Range("b", AverageStock { qty: 10, value: 1000 }));
    }

    #[test]
    fn a_receipt_fills_the_oldest_shortage_before_it_enters_the_stock() {
        let events = [ev(1, 2, 10), ev(2, -5, 70), ev(3, -1, 80), ev(4, 2, 100), ev(5, 4, 30)];
        // 2@10 + 2@100 + 1 open at 70, and 1 open at 80.
        let f = fold(&events[..4]);
        assert_eq!(values(&f.costings), vec![290, 80]);
        assert_eq!(open_shortage(&f.costings), (2, 150));
        assert_eq!(f.stock, AverageStock::default());
        // Two of the four at 30 fill the rest, and two enter the stock.
        let f = fold(&events);
        assert_eq!(values(&f.costings), vec![250, 30]);
        assert_eq!(open_shortage(&f.costings), (0, 0));
        assert_eq!(f.stock, AverageStock { qty: 2, value: 60 });
    }

    /// An adjustment revalues every issue of its range and the closing stock.
    #[test]
    fn an_adjustment_revalues_the_whole_range() {
        let events = [ev(1, -4, 0), ev(2, 10, 100), adjust(3, 200), ev(4, -1, 0)];
        let f = fold(&in_range("a", &events));
        assert_eq!(values(&f.costings), vec![480, 120]);
        assert_eq!(f.stock, AverageStock { qty: 5, value: 600 });
        assert_eq!(f.unapplied, None);
    }

    #[test]
    fn an_adjustment_without_a_stock_that_can_carry_it_stays_unapplied() {
        // No quantity. The next range does not take the value.
        let mut events = in_range("a", &[adjust(1, 90), adjust(2, 10)]);
        events.extend(in_range("b", &[ev(3, 1, 7)]));
        let f = fold(&events);
        assert_eq!(f.stock, AverageStock { qty: 1, value: 7 });
        assert_eq!(f.unapplied, Some(Unapplied { trx_line_id: 1, value: 100 }));
        assert_eq!(f.resume, Resume::Opening);
        // A reversal in the same range removes it.
        let f = fold(&in_range("a", &[adjust(1, 90), adjust(2, -90)]));
        assert_eq!(f.unapplied, None);
        // More than the value of the range.
        let f = fold(&in_range("a", &[ev(1, 2, 10), adjust(2, -21)]));
        assert_eq!(f.stock, AverageStock { qty: 2, value: 20 });
        assert_eq!(f.unapplied, Some(Unapplied { trx_line_id: 2, value: -21 }));
        // The moving weighted average has no adjustment.
        let f = fold(&[ev(1, 2, 10), adjust(2, 5)]);
        assert_eq!(f.unapplied, Some(Unapplied { trx_line_id: 2, value: 5 }));
    }

    /// Every stream of five small events, as a moving average, as two ranges and
    /// as one range: no value is lost, an empty stock has no value, each issue of
    /// a range is within one unit of the exact average, and a fold that resumes
    /// gives the same result.
    #[test]
    fn every_small_stream_conserves_value_and_resumes() {
        let choices = [
            ev(0, 1, 1),
            ev(0, 2, 3),
            // A receipt that costs 10 for 3 units.
            AverageEvent { value: 10, ..ev(0, 3, 0) },
            ev(0, -1, 2),
            ev(0, -2, 5),
            ev(0, -4, 1),
            adjust(0, 5),
            adjust(0, -4),
        ];
        const RANGES: [[Option<&str>; 5]; 4] = [
            [None; 5],
            [Some("a"); 5],
            [Some("a"), Some("a"), Some("b"), Some("b"), Some("b")],
            [None, Some("a"), Some("a"), Some("a"), None],
        ];
        for code in 0..choices.len().pow(5) {
            let mut rest = code;
            let plain: Vec<AverageEvent> = (1..=5)
                .map(|id| {
                    let e = choices[rest % choices.len()];
                    rest /= choices.len();
                    AverageEvent { trx_line_id: id, ..e }
                })
                .collect();
            for ranges in RANGES {
                let events: Vec<AverageEvent> = plain
                    .iter()
                    .zip(ranges)
                    .map(|(e, range)| AverageEvent { range, ..*e })
                    .collect();
                check(&events);
            }
        }
    }

    fn check(events: &[AverageEvent]) {
        let f = fold(events);
        let (short_qty, short_value) = open_shortage(&f.costings);
        let received: i128 = events
            .iter()
            .filter(|e| e.qty >= 0)
            .map(|e| e.value)
            .sum();
        let issued: i128 = values(&f.costings).iter().sum();
        let unapplied = f.unapplied.map_or(0, |u| u.value);
        assert_eq!(received, issued - short_value + f.stock.value + unapplied, "{events:?}");
        assert_eq!(events.iter().map(|e| e.qty).sum::<i64>(), f.stock.qty - short_qty);
        assert!(f.stock.value >= 0 && (f.stock.qty > 0 || f.stock.value == 0), "{events:?}");
        assert!(f.stock.qty == 0 || short_qty == 0, "{events:?}");
        assert!(f.costings.iter().all(|c| c.authoritative_value >= 0), "{events:?}");

        // One range from an empty opening: compare with the exact average.
        if events.iter().all(|e| e.range == Some("a")) && short_qty == 0 && unapplied == 0 {
            let qty: i128 = events.iter().filter(|e| e.qty > 0).map(|e| e.qty as i128).sum();
            for c in &f.costings {
                let exact = received * c.qty as i128;
                assert!((c.authoritative_value * qty - exact).abs() <= qty, "{events:?}");
            }
        }

        for cut in 1..events.len() {
            let head = fold(&events[..cut]);
            if open_shortage(&head.costings).0 > 0 || head.unapplied.is_some() {
                continue;
            }
            let (from, opening) = match head.resume {
                Resume::Frontier => (cut, head.stock),
                Resume::Range(start, stock) => {
                    (events.iter().position(|e| e.range == Some(start)).unwrap(), stock)
                }
                Resume::Opening => (0, AverageStock::default()),
            };
            let tail = average_fold(opening, &events[from..]);
            assert_eq!(tail.stock, f.stock, "{events:?} cut {cut}");
            assert_eq!(tail.unapplied, f.unapplied, "{events:?} cut {cut}");
            let kept = f.costings.len() - tail.costings.len();
            assert_eq!(tail.costings, f.costings[kept..], "{events:?} cut {cut}");
            assert_eq!(head.costings[..kept], f.costings[..kept], "{events:?} cut {cut}");
        }
    }
}
