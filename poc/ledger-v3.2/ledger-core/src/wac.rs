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
use crate::strict::{DepletionCosting, StrictEvent};

/// The stock of an average cost pool at one position in its stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AverageStock {
    pub qty: i64,
    pub value: i128,
}

/// Cost a pool's stream at the moving weighted average. `events` MUST arrive in
/// business order `(posted_at, id)`, as for `strict_fold`.
///
/// An issue takes its share of the stock's value, and the issue that empties
/// the stock takes all of it. If an issue finds too little stock, the rest is a
/// shortage at the issue's observed cost. Every later receipt fills open
/// shortages first, oldest issue first, and only the remainder enters the
/// stock. So the stock and a shortage never exist together, and when no
/// shortage is open the receipts' value equals the issues' value plus the
/// stock's value exactly.
///
/// `opening` cannot express an open shortage. A caller whose pool was short at
/// the checkpoint must fold the whole stream from an empty opening.
pub fn average_fold(
    opening: AverageStock,
    events: &[StrictEvent],
) -> (Vec<DepletionCosting>, AverageStock) {
    let mut stock = opening;
    let mut costings: Vec<DepletionCosting> = Vec::new();
    // Indexes into `costings` with `uncovered_qty > 0`, oldest first.
    let mut short: VecDeque<usize> = VecDeque::new();

    for ev in events {
        if ev.qty > 0 {
            let mut available = ev.qty;
            while available > 0 {
                let Some(&idx) = short.front() else { break };
                let c = &mut costings[idx];
                let take = available.min(c.uncovered_qty);
                c.authoritative_value += take as i128 * ev.unit_cost as i128;
                c.uncovered_qty -= take;
                available -= take;
                if c.uncovered_qty == 0 {
                    short.pop_front();
                }
            }
            stock.qty += available;
            stock.value += available as i128 * ev.unit_cost as i128;
            continue;
        }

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

    for c in &mut costings {
        c.authoritative_value += c.uncovered_qty as i128 * c.observed_unit_cost as i128;
        c.authoritative_unit_cost = banker_div(c.authoritative_value, c.qty);
    }
    (costings, stock)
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

    fn ev(id: i64, qty: i64, unit_cost: i64) -> StrictEvent {
        StrictEvent { trx_line_id: id, qty, unit_cost }
    }

    fn values(costings: &[DepletionCosting]) -> Vec<i128> {
        costings.iter().map(|c| c.authoritative_value).collect()
    }

    /// 10@200 dated before 10@100 and an issue of 5: the issue costs 750.
    #[test]
    fn a_backdated_receipt_changes_the_later_issue() {
        let (c, stock) =
            average_fold(AverageStock::default(), &[ev(3, 10, 200), ev(1, 10, 100), ev(2, -5, 100)]);
        assert_eq!(values(&c), vec![750]);
        assert_eq!(stock, AverageStock { qty: 15, value: 2250 });
    }

    /// An issue never changes because of a receipt that is dated after it.
    #[test]
    fn a_later_receipt_does_not_change_an_earlier_issue() {
        let (c, stock) =
            average_fold(AverageStock::default(), &[ev(1, 10, 100), ev(2, -5, 0), ev(3, 10, 200)]);
        assert_eq!(values(&c), vec![500]);
        assert_eq!(stock, AverageStock { qty: 15, value: 2500 });
    }

    #[test]
    fn a_receipt_fills_the_oldest_shortage_before_it_enters_the_stock() {
        let events = [ev(1, 2, 10), ev(2, -5, 70), ev(3, -1, 80), ev(4, 2, 100), ev(5, 4, 30)];
        // 2@10 + 2@100 + 1 open at 70, and 1 open at 80.
        let (c, stock) = average_fold(AverageStock::default(), &events[..4]);
        assert_eq!(values(&c), vec![290, 80]);
        assert_eq!(crate::strict::open_shortage(&c), (2, 150));
        assert_eq!(stock, AverageStock::default());
        // Two of the four at 30 fill the rest, and two enter the stock.
        let (c, stock) = average_fold(AverageStock::default(), &events);
        assert_eq!(values(&c), vec![250, 30]);
        assert_eq!(crate::strict::open_shortage(&c), (0, 0));
        assert_eq!(stock, AverageStock { qty: 2, value: 60 });
    }

    /// Every stream of five small events: no value is lost, an empty stock has
    /// no value, and a fold that resumes from a checkpoint gives the same result.
    #[test]
    fn every_small_stream_conserves_value_and_resumes() {
        const CHOICES: [(i64, i64); 7] =
            [(1, 1), (2, 3), (3, 4), (-1, 2), (-2, 5), (-3, 2), (-4, 1)];
        for code in 0..CHOICES.len().pow(5) {
            let mut rest = code;
            let events: Vec<StrictEvent> = (1..=5)
                .map(|id| {
                    let (qty, cost) = CHOICES[rest % CHOICES.len()];
                    rest /= CHOICES.len();
                    ev(id, qty, cost)
                })
                .collect();
            let (costings, stock) = average_fold(AverageStock::default(), &events);
            let (short_qty, short_value) = crate::strict::open_shortage(&costings);
            let received: i128 =
                events.iter().filter(|e| e.qty > 0).map(|e| e.qty as i128 * e.unit_cost as i128).sum();
            let issued: i128 = values(&costings).iter().sum();
            assert_eq!(received, issued - short_value + stock.value, "{events:?}");
            assert_eq!(events.iter().map(|e| e.qty).sum::<i64>(), stock.qty - short_qty);
            assert!(stock.value >= 0 && (stock.qty > 0 || stock.value == 0), "{events:?}");
            assert!(stock.qty == 0 || short_qty == 0, "{events:?}");

            for cut in 1..events.len() {
                let (head, mid) = average_fold(AverageStock::default(), &events[..cut]);
                if crate::strict::open_shortage(&head).0 > 0 {
                    continue;
                }
                let (tail, end) = average_fold(mid, &events[cut..]);
                assert_eq!(end, stock, "{events:?} cut {cut}");
                assert_eq!([head, tail].concat(), costings, "{events:?} cut {cut}");
            }
        }
    }
}
