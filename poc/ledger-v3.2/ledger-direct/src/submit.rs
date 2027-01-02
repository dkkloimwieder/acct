//! `ledger_submit_trx` — the v3.2 direct hot path (design-v3.2 §3/§4), plus the
//! shared `apply_submission` the staging drain reuses.
//!
//! Wire contract (§4): callers send inventory facts only — `(pool_id,
//! line_type, qty)` per line, and the total `value` of each receipt. The ledger resolves debit/credit (and
//! the STD variance account) from `posting_account_map`; a touched pool with no
//! row there fails loud (MissingPostingAccounts) regardless of method.
//!
//! Per-submission pipeline:
//!   0. backpressure admission check (direct path only, recalc-c §5): a
//!      submission touching a throttled pool is rejected with SQLSTATE 53400
//!      before any write — one empty-index probe in the common case
//!   1. INSERT trx. If the ledger already has this `(trx_type, source_id)`, the
//!      submission is a repeat: with the same content it returns the id of the
//!      first trx and ends here, with other content it raises `EntryConflict:`
//!   2. one UNLOCKED reference-data read resolves every touched pool's method,
//!      basis, posting accounts, and standard cost (not the contended hot
//!      state — legitimately outside any critical section)
//!   3. ledger-core phase — STD / specific lines, in original submission
//!      order: pool-row locks (ascending), hydrate, `plan_apply`, bulk write
//!   4. commutative phase — WAC / FIFO / LIFO lines, sorted by (pool_id,
//!      submission index): one CTE statement per line
//!
//! Lock order is a fixed two-tier global order — ledger-core pool-row locks
//! (ascending) strictly before any commutative tuple lock (ascending pool) —
//! so concurrent mixed-method submissions cannot deadlock: every transaction
//! acquires all tier-1 locks before its first tier-2 lock, and each tier is
//! internally sorted. Cross-pool line order is semantically free (each line
//! touches only its own pool); within one pool, submission order is preserved
//! (same-pool lines share a dispatch path and the sort is stable on index).
//!
//! A manual average cost adjustment is a `manual_adjustment_line` with `qty` 0
//! and a signed `value`. It is valid only for a pool whose item uses a period
//! weighted average on that date (design-v3.2 §5.1c).
//!
//! A `transfer_receipt_line` names the shipment that it receives in
//! `shipment_line_id`, and has no `value`. It takes its cost from that shipment
//! (design-v3.2 §5.1d).
//!
//! Any line failure raises ereport(ERROR) and aborts the whole submission —
//! the trx row and every already-applied line roll back together.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use ledger_core::{
    banker_div, plan_apply, LineType, PoolMethod, PostingAccounts, ProvisionalBasis, TrxLineRequest,
};
use pgrx::prelude::*;
use serde::Deserialize;

use crate::cte;
use crate::ledger_error_map;
use ledger_spi_common::line_type::decode_line_type;
use ledger_spi_common::{bulk_write, hydration, pool_row_lock};

/// JSONB element shape for `lines[]` (and `ledger_inbox.lines`). Posting
/// accounts are NOT on the line (§3.7/§4). An unknown field is an error, so a
/// misspelled `value` cannot pass as a missing one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LineJson {
    pub pool_id: i64,
    pub line_type: String,
    #[serde(default)]
    pub source_id: Option<i64>,
    /// Whole stock units of the item (design-v3.2 §3.4).
    pub qty: i64,
    /// The total value of a receipt, or the signed value of a manual average cost
    /// adjustment.
    #[serde(default)]
    pub value: Option<i64>,
    /// The `trx_line.id` of the shipment that a transfer receipt receives.
    #[serde(default)]
    pub shipment_line_id: Option<i64>,
}

/// Per-pool config resolved by the unlocked reference-data read.
struct PoolCfg {
    method: PoolMethod,
    basis: ProvisionalBasis,
    sku_id: i64,
    location_id: i64,
    accounts: Option<PostingAccounts>,
    standard_cost: Option<i64>,
}

/// Caller-facing SPI: submit one transaction.
///
/// `trx_type` is the SQL trx_type enum text (po_receipt, transfer_shipment, …).
/// `posted_at` is RFC3339 text and MUST be the true business/effective time —
/// it lands on every trx_line as the recalc engine's R-1 ordering key
/// (recalc-d D1).
/// `lines` is a JSONB array of `{pool_id, line_type, source_id?, qty}`. A receipt also
/// has its total `value`. A manual average cost adjustment has a `value` and `qty` 0.
/// A transfer receipt has `shipment_line_id` and no `value`.
///
/// Returns the trx.id. A caller that did not get the answer sends the same call
/// again, and gets the id of the first trx, also after the period is closed. Raises
/// ereport!(ERROR, ...) on any failure; the caller's user-tx then aborts.
#[pg_extern]
fn ledger_submit_trx(trx_type: &str, source_id: i64, posted_at: &str, lines: pgrx::JsonB) -> i64 {
    let posted_at: DateTime<Utc> = match DateTime::parse_from_rfc3339(posted_at) {
        Ok(t) => t.with_timezone(&Utc),
        Err(e) => bail(
            PgSqlErrorCode::ERRCODE_INVALID_DATETIME_FORMAT,
            format!("ledger_submit_trx: posted_at not RFC3339: {e}"),
        ),
    };
    let line_jsons: Vec<LineJson> = match serde_json::from_value(lines.0) {
        Ok(v) => v,
        Err(e) => bail(
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            format!("ledger_submit_trx: lines JSONB decode failed: {e}"),
        ),
    };
    apply_submission(trx_type, source_id, posted_at, &line_jsons, true)
}

/// Fail if the period of this date is closed or pending close (0046). The drain does
/// not call it, because a pending close posts the entries that are already queued.
///
/// It runs after the entry, because a close takes the rows of the pools before it
/// takes the lock that this test needs.
fn refuse_closed_date(posted_at: DateTime<Utc>) {
    Spi::run_with_args(
        "SELECT refuse_closed_date($1::timestamptz)",
        &[posted_at.to_rfc3339().into()],
    )
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: period test failed: {e}"),
        )
    })
}

/// The full submission pipeline (shared by `ledger_submit_trx` and the staging
/// drain). Raises ereport!(ERROR, ...) on any failure.
///
/// `direct` turns on the two admission checks, of the backpressure (recalc-c §5) and
/// of the period. The staging drain sets it to false, because the triggers of
/// `ledger_inbox` made both checks at enqueue time — admitted work is applied, never
/// retroactively failed.
pub(crate) fn apply_submission(
    trx_type: &str,
    source_id: i64,
    posted_at: DateTime<Utc>,
    line_jsons: &[LineJson],
    direct: bool,
) -> i64 {
    if trx_type == "revaluation_run" || line_jsons.iter().any(|l| l.line_type == "revaluation_line")
    {
        bail(
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            "StandardCost: only ledger_change_standard_cost() posts a revaluation".to_string(),
        );
    }
    // The engine numbers its own cost_adjustment entries, so an entry of a caller can
    // take a number that the engine needs later.
    if !matches!(
        trx_type,
        "po_receipt"
            | "wo_completion"
            | "inv_adjustment"
            | "transfer_shipment"
            | "transfer_receipt"
            | "manual_adjustment"
    ) {
        bail(
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            format!("EntryType: a caller cannot submit an entry of the type '{trx_type}'"),
        );
    }

    // Decode lines; a line with no quantity and no value is a no-op. So a line with
    // quantity 0 below is a manual adjustment.
    let mut lines: Vec<TrxLineRequest> = Vec::with_capacity(line_jsons.len());
    for l in line_jsons {
        if l.qty == 0 && l.value.unwrap_or(0) == 0 {
            continue;
        }
        let lt = match decode_line_type(&l.line_type) {
            Some(t) => t,
            None => bail(
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                format!("ledger_submit_trx: unknown line_type '{}'", l.line_type),
            ),
        };
        let is_transfer_receipt = lt == LineType::TransferReceiptLine;
        if is_transfer_receipt != l.shipment_line_id.is_some()
            || (is_transfer_receipt && (l.qty < 0 || l.value.is_some()))
        {
            bail(
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "TransferReceipt: pool {}: a transfer_receipt_line, and no other line, needs \
                     a shipment_line_id, a positive qty and no value",
                    l.pool_id
                ),
            );
        }
        let value_fits = match l.value {
            Some(value) if l.qty > 0 => value >= 0,
            Some(_) => l.qty == 0 && lt == LineType::ManualAdjustmentLine,
            None => l.qty < 0 || is_transfer_receipt,
        };
        if !value_fits {
            bail(
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "LineValue: pool {}: a receipt needs its total value, which is not negative. \
                     A manual_adjustment_line with qty 0 needs a value. No other line has one",
                    l.pool_id
                ),
            );
        }
        lines.push(TrxLineRequest {
            pool_id: l.pool_id,
            line_type: lt,
            source_id: l.source_id,
            qty: l.qty,
            value: l.value.unwrap_or(0),
            shipment_line_id: l.shipment_line_id,
        });
    }

    // Its trx row would take the (trx_type, source_id) of the real entry.
    if lines.is_empty() {
        bail(
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "EmptyEntry: {trx_type} {source_id} has no line with a quantity or a value"
            ),
        );
    }

    let touched: Vec<i64> =
        lines.iter().map(|l| l.pool_id).collect::<BTreeSet<i64>>().into_iter().collect();
    if direct {
        check_backpressure(&touched);
    }

    // 1. The trx row, shared by both phases. It is the first write, because a repeat
    //    must not reach the checks below: its own first copy can make them fail, for
    //    example when that copy received all the units of a shipment.
    let trx_id = match bulk_write::insert_trx(trx_type, source_id, posted_at) {
        Ok(Some(id)) => id,
        Ok(None) => return first_trx(trx_type, source_id, posted_at, &lines),
        Err(e) => bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: trx insert failed: {e}"),
        ),
    };

    // 2. Unlocked reference-data read for every touched pool. Fails loud on an
    //    unknown pool or a missing posting_account_map row (§4).
    let cfgs = resolve_cfgs(&touched, posted_at);
    for pid in &touched {
        let cfg = match cfgs.get(pid) {
            Some(c) => c,
            None => {
                ledger_error_map::raise_ledger_error(ledger_core::LedgerError::UnknownPool(*pid));
                unreachable!()
            }
        };
        if cfg.accounts.is_none() {
            ledger_error_map::raise_ledger_error(
                ledger_core::LedgerError::MissingPostingAccounts {
                    sku_id: cfg.sku_id,
                    location_id: cfg.location_id,
                },
            );
            unreachable!()
        }
    }

    for line in &lines {
        if line.qty == 0 {
            require_period_average(line.pool_id, &cfgs[&line.pool_id], posted_at);
        }
    }

    require_shipments(&lines, &cfgs, posted_at);

    let is_core = |pid: i64| {
        matches!(
            cfgs.get(&pid).map(|c| c.method),
            Some(PoolMethod::Std) | Some(PoolMethod::Specific)
        )
    };

    // 3. Ledger-core phase (STD / specific), original submission order.
    // The units of each shipment that earlier lines of this batch receive.
    let mut planned: HashMap<i64, i64> = HashMap::new();
    let core_lines: Vec<TrxLineRequest> = lines
        .iter()
        .filter(|l| is_core(l.pool_id))
        .map(|l| {
            let value = match l.shipment_line_id {
                Some(shipment) => {
                    let before = planned.entry(shipment).or_default();
                    let share = next_transfer_share(l, *before);
                    *before += l.qty;
                    share
                }
                None => l.value,
            };
            TrxLineRequest { value, ..l.clone() }
        })
        .collect();
    if !core_lines.is_empty() {
        let core_pools: Vec<i64> = core_lines
            .iter()
            .map(|l| l.pool_id)
            .collect::<BTreeSet<i64>>()
            .into_iter()
            .collect();
        if let Err(e) = pool_row_lock::lock_pool_rows(&core_pools) {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: pool-row lock acquisition failed: {e}"),
            );
        }
        let mut snapshot = match hydration::hydrate_snapshot(&core_pools, posted_at) {
            Ok(s) => s,
            Err(e) => bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: snapshot hydration failed: {e}"),
            ),
        };
        let mut plan = match plan_apply(&mut snapshot, &core_lines, posted_at) {
            Ok(p) => p,
            Err(err) => {
                ledger_error_map::raise_ledger_error(err);
                unreachable!()
            }
        };
        plan.coalesce_aggregates();
        if let Err(e) = bulk_write::apply_plan_result(trx_id, posted_at, &plan) {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: bulk-write failed: {e}"),
            );
        }
    }

    // 4. Commutative phase (WAC / FIFO / LIFO), sorted by (pool_id, submission
    //    index) — the tier-2 ascending tuple-lock order.
    let mut cte_lines: Vec<&TrxLineRequest> =
        lines.iter().filter(|l| !is_core(l.pool_id)).collect();
    cte_lines.sort_by_key(|l| l.pool_id);

    let posted_at_txt = posted_at.to_rfc3339();
    for line in cte_lines {
        let cfg = cfgs.get(&line.pool_id).expect("validated above");
        if line.qty == 0 {
            dispatch_adjustment(line, cfg, trx_id, &posted_at_txt);
        } else {
            dispatch_cte_line(line, cfg, trx_id, &posted_at_txt);
        }
    }

    if direct {
        refuse_closed_date(posted_at);
    }
    trx_id
}

/// What a caller sends for one line: pool, line type, source id, quantity, value and
/// shipment. The value is 0 for a line that sends none.
type SentLine = (i64, String, Option<i64>, i64, i64, Option<i64>);

/// The id of the trx that the ledger already has for this `(trx_type, source_id)`.
/// Raises `EntryConflict:` if that trx has another date or other lines.
///
/// The ledger keeps everything that a caller sends, so this compares the values
/// themselves. The order of the lines counts only within one pool.
fn first_trx(
    trx_type: &str,
    source_id: i64,
    posted_at: DateTime<Utc>,
    lines: &[TrxLineRequest],
) -> i64 {
    let (trx_id, same_date, first) =
        Spi::connect_mut(|client| -> Result<(i64, bool, Vec<SentLine>), pgrx::spi::Error> {
            let trx = client
                .update(
                    "SELECT id, posted_at = $3::timestamptz FROM trx \
                      WHERE trx_type = $1::trx_type AND source_id = $2",
                    None,
                    &[trx_type.into(), source_id.into(), posted_at.to_rfc3339().into()],
                )?
                .first();
            let trx_id = trx.get::<i64>(1)?.expect("trx.id NOT NULL");
            let same_date = trx.get::<bool>(2)?.expect("trx.posted_at NOT NULL");
            // The ledger computes the value of a transfer receipt.
            let mut table = client.update(
                "SELECT pool_id, line_type::text, source_id, qty, \
                        CASE WHEN shipment_line_id IS NULL THEN COALESCE(value_amount, 0) \
                             ELSE 0 END, \
                        shipment_line_id \
                   FROM trx_line WHERE trx_id = $1 ORDER BY pool_id, id",
                None,
                &[trx_id.into()],
            )?;
            let mut first = Vec::new();
            while let Some(row) = table.next() {
                first.push((
                    row.get(1)?.expect("trx_line.pool_id NOT NULL"),
                    row.get(2)?.expect("trx_line.line_type NOT NULL"),
                    row.get(3)?,
                    row.get(4)?.expect("trx_line.qty NOT NULL"),
                    row.get(5)?.expect("COALESCE is NOT NULL"),
                    row.get(6)?,
                ));
            }
            Ok((trx_id, same_date, first))
        })
        .unwrap_or_else(|e| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: read of {trx_type} {source_id} failed: {e}"),
            )
        });

    let mut sent: Vec<SentLine> = lines
        .iter()
        .map(|l| {
            let line_type = l.line_type.as_sql().to_string();
            (l.pool_id, line_type, l.source_id, l.qty, l.value, l.shipment_line_id)
        })
        .collect();
    sent.sort_by_key(|l| l.0);

    if !same_date || sent != first {
        let other = if same_date { "other lines" } else { "another date" };
        bail(
            PgSqlErrorCode::ERRCODE_UNIQUE_VIOLATION,
            format!(
                "EntryConflict: {trx_type} {source_id} is already in the ledger as trx {trx_id}, \
                 with {other}"
            ),
        );
    }
    trx_id
}

/// Reject a manual adjustment of a pool that has no period weighted average on
/// the date of the adjustment.
fn require_period_average(pool_id: i64, cfg: &PoolCfg, posted_at: DateTime<Utc>) {
    let has_range = cfg.method == PoolMethod::Wac
        && Spi::get_one_with_args::<bool>(
            "SELECT average_range_start($1, $2::timestamptz) IS NOT NULL",
            &[cfg.sku_id.into(), posted_at.to_rfc3339().into()],
        )
        .unwrap_or_else(|e| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: average range read failed on pool {pool_id}: {e}"),
            )
        })
        .unwrap_or(false);
    if !has_range {
        bail(
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "ledger_submit_trx: pool {pool_id} has no period weighted average on {}, so a \
                 manual cost adjustment is not possible",
                posted_at.date_naive()
            ),
        );
    }
}

/// The value that a transfer receipt takes, after the receipts of the same
/// shipment that are already in the ledger and `planned` units of this submission
/// that are not.
fn next_transfer_share(line: &TrxLineRequest, planned: i64) -> i64 {
    Spi::connect_mut(|client| -> Result<Option<i64>, pgrx::spi::Error> {
        client
            .update(
                "SELECT transfer_share($1, (SELECT COALESCE(sum(qty), 0)::bigint FROM trx_line \
                                             WHERE shipment_line_id = $1) + $3, $2)",
                None,
                &[line.shipment_line_id.into(), line.qty.into(), planned.into()],
            )?
            .first()
            .get::<i64>(1)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: transfer cost read failed on pool {}: {e}", line.pool_id),
        )
    })
    .expect("require_shipments found the shipment")
}

/// Make sure that each transfer receipt matches its shipment: the same item and
/// method, another location, a date that is not before the shipment, and no more
/// units than the shipment still has. The row locks, in ascending order, keep two
/// receipts of one shipment apart.
fn require_shipments(
    lines: &[TrxLineRequest],
    cfgs: &HashMap<i64, PoolCfg>,
    posted_at: DateTime<Utc>,
) {
    let mut by_shipment: BTreeMap<i64, Vec<&TrxLineRequest>> = BTreeMap::new();
    for line in lines {
        if let Some(shipment) = line.shipment_line_id {
            by_shipment.entry(shipment).or_default().push(line);
        }
    }
    for (shipment, receipts) in by_shipment {
        let reject = |why: String| -> ! {
            bail(
                PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
                format!("TransferReceipt: shipment line {shipment} {why}"),
            )
        };
        let found = Spi::connect_mut(
            |client| -> Result<Option<(i64, i64, String, bool, i64)>, pgrx::spi::Error> {
                let mut t = client.update(
                    "SELECT s.pool_id, p.sku_id, p.method::text, s.posted_at <= $2::timestamptz, \
                            -s.qty \
                       FROM trx_line s JOIN pool p ON p.id = s.pool_id \
                      WHERE s.id = $1 AND s.line_type = 'transfer_shipment_line' AND s.qty < 0 \
                        FOR NO KEY UPDATE OF s",
                    None,
                    &[shipment.into(), posted_at.to_rfc3339().into()],
                )?;
                let Some(row) = t.next() else { return Ok(None) };
                let received = client
                    .update(
                        "SELECT COALESCE(sum(qty), 0)::bigint FROM trx_line \
                          WHERE shipment_line_id = $1",
                        None,
                        &[shipment.into()],
                    )?
                    .first()
                    .get::<i64>(1)?
                    .expect("COALESCE is NOT NULL");
                Ok(Some((
                    row.get(1)?.expect("pool_id NOT NULL"),
                    row.get(2)?.expect("sku_id NOT NULL"),
                    row.get(3)?.expect("method NOT NULL"),
                    row.get(4)?.expect("posted_at NOT NULL"),
                    row.get::<i64>(5)?.expect("qty NOT NULL") - received,
                )))
            },
        )
        .unwrap_or_else(|e| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_submit_trx: read of shipment line {shipment} failed: {e}"),
            )
        });
        let Some((from_pool, sku_id, method, dated, open)) = found else {
            reject("does not exist, or is not a transfer shipment".to_string())
        };
        if !dated {
            reject(format!("is dated after its receipt on {posted_at}"));
        }
        for line in &receipts {
            let cfg = &cfgs[&line.pool_id];
            if line.pool_id == from_pool || cfg.sku_id != sku_id || cfg.method.as_sql() != method {
                reject(format!(
                    "left pool {from_pool}, and pool {} is not another location of the same item \
                     with the same cost method",
                    line.pool_id
                ));
            }
        }
        let arriving: i128 = receipts.iter().map(|l| l.qty as i128).sum();
        if arriving > open as i128 {
            reject(format!("has {open} units in transit, and {arriving} arrive"));
        }
    }
}

/// One manual average cost adjustment: the line type's account pair, swapped for
/// a negative value.
fn dispatch_adjustment(
    line: &TrxLineRequest,
    cfg: &PoolCfg,
    trx_id: i64,
    posted_at_txt: &str,
) {
    let accounts = cfg.accounts.as_ref().expect("validated in apply_submission");
    let (rcv_debit, rcv_credit) = accounts.pair_for(line.line_type);
    let (debit, credit) = if line.value > 0 { (rcv_debit, rcv_credit) } else { (rcv_credit, rcv_debit) };
    let res = cte::wac_adjust(
        line.pool_id,
        line.value,
        trx_id,
        line.line_type.as_sql(),
        line.source_id,
        posted_at_txt,
        debit,
        credit,
    );
    expect_row(res, "average cost adjustment", line.pool_id);
}

/// One commutative line: pick the statement by (method, qty sign), the account
/// pair by line_type (receipt direction, swapped for depletions — the §3.7
/// uniform direction rule).
fn dispatch_cte_line(line: &TrxLineRequest, cfg: &PoolCfg, trx_id: i64, posted_at_txt: &str) {
    let lt = line.line_type.as_sql();
    let accounts = cfg.accounts.as_ref().expect("validated in apply_submission");

    // The map stores each pair in the receipt direction.
    let (rcv_debit, rcv_credit) = accounts.pair_for(line.line_type);

    match (cfg.method, line.qty > 0) {
        (PoolMethod::Wac | PoolMethod::Fifo | PoolMethod::Lifo, true) => {
            let value = match line.shipment_line_id {
                Some(_) => next_transfer_share(line, 0),
                None => line.value,
            };
            let res = cte::receipt(
                line.pool_id,
                line.qty,
                banker_div(value as i128, line.qty),
                value,
                line.shipment_line_id,
                trx_id,
                lt,
                line.source_id,
                posted_at_txt,
                rcv_debit,
                rcv_credit,
            );
            expect_row(res, "receipt", line.pool_id);
        }
        (PoolMethod::Wac, false) => {
            let res = cte::wac_deplete(
                line.pool_id,
                abs_qty(line),
                trx_id,
                lt,
                line.source_id,
                posted_at_txt,
                rcv_credit,
                rcv_debit,
                basis_cost(line.pool_id, cfg),
                cfg.standard_cost,
            );
            expect_row(res, "wac depletion", line.pool_id);
        }
        (PoolMethod::Fifo | PoolMethod::Lifo, false) => {
            let res = cte::fl_deplete(
                line.pool_id,
                abs_qty(line),
                basis_cost(line.pool_id, cfg),
                cfg.standard_cost,
                trx_id,
                lt,
                line.source_id,
                posted_at_txt,
                rcv_credit,
                rcv_debit,
            );
            expect_row(res, "fifo/lifo depletion", line.pool_id);
        }
        (PoolMethod::Std | PoolMethod::Specific, _) => unreachable!("core methods filtered out"),
    }
}

/// The cost of a quantity without stock, by `pool.provisional_basis`. None means the
/// average before the depletion, which the statement reads itself: the running_avg
/// basis, and a pool with no purchase yet.
fn basis_cost(pool_id: i64, cfg: &PoolCfg) -> Option<i64> {
    match cfg.basis {
        ProvisionalBasis::RunningAvg => None,
        ProvisionalBasis::LastPurchase => last_purchase_cost(pool_id),
        ProvisionalBasis::Standard => match cfg.standard_cost {
            Some(c) => Some(c),
            None => {
                ledger_error_map::raise_ledger_error(ledger_core::LedgerError::MissingStandardCost {
                    sku_id: cfg.sku_id,
                    location_id: cfg.location_id,
                });
                unreachable!()
            }
        },
    }
}

/// Unit cost of the pool's latest purchase receipt in business order. Runs
/// after this submission's earlier lines, so it sees their receipts.
fn last_purchase_cost(pool_id: i64) -> Option<i64> {
    Spi::connect_mut(|client| -> Result<Option<i64>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT unit_cost FROM trx_line \
              WHERE pool_id = $1 AND line_type = 'po_receipt_line' AND qty > 0 \
              ORDER BY posted_at DESC, id DESC LIMIT 1",
            None,
            &[pool_id.into()],
        )?;
        match t.next() {
            Some(row) => row.get::<i64>(1),
            None => Ok(None),
        }
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: last purchase read failed on pool {pool_id}: {e}"),
        )
    })
}

fn abs_qty(line: &TrxLineRequest) -> i64 {
    match line.qty.checked_abs() {
        Some(a) => a,
        None => bail(
            PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("ledger_submit_trx: qty.abs() overflow on pool {}", line.pool_id),
        ),
    }
}

/// The statements always write their line; an empty result means a bug, not a business condition.
fn expect_row(res: Result<Option<i64>, pgrx::spi::Error>, what: &str, pool_id: i64) {
    match res {
        Ok(Some(_)) => {}
        Ok(None) => bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: {what} on pool {pool_id} returned no trx_line id"),
        ),
        Err(e) => bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: {what} on pool {pool_id} failed: {e}"),
        ),
    }
}

/// Admission control (recalc-c §5): reject a submission touching a
/// backpressure-throttled pool with SQLSTATE 53400. The probe doubles as the
/// design's cheap global "backpressure active" flag — the throttled set is
/// empty in the common case, so the ANY-lookup is one empty-index probe; only
/// an engaged pool makes it a consult. No-op lines were dropped before
/// `touched` was built, matching the `ledger_inbox` trigger's gate.
fn check_backpressure(touched: &[i64]) {
    if touched.is_empty() {
        return;
    }
    let ids: Vec<i64> = touched.to_vec();
    let hit = Spi::connect(|client| -> Result<Option<(i64, i64)>, pgrx::spi::Error> {
        let mut t = client.select(
            "SELECT pool_id, engage_events FROM recalc_backpressure \
              WHERE pool_id = ANY($1::bigint[]) \
              ORDER BY pool_id LIMIT 1",
            None,
            &[ids.into()],
        )?;
        Ok(match t.next() {
            Some(row) => Some((
                row.get::<i64>(1)?.expect("recalc_backpressure.pool_id NOT NULL"),
                row.get::<i64>(2)?.expect("recalc_backpressure.engage_events NOT NULL"),
            )),
            None => None,
        })
    })
    .unwrap_or_else(|e: pgrx::spi::Error| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: backpressure probe failed: {e}"),
        )
    });
    if let Some((pool_id, engage_events)) = hit {
        bail(
            PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED,
            format!(
                "ledger_submit_trx: pool {pool_id} is backpressure-throttled \
                 (unsettled backlog {engage_events} reached bound)"
            ),
        );
    }
}

/// Resolve method / basis / posting accounts / standard cost for every touched
/// pool in one UNLOCKED reference-data read (static config, not the contended
/// hot state). A pool absent from `pool` is absent from the map (UnknownPool);
/// a pool with no posting_account_map row gets `accounts: None`
/// (MissingPostingAccounts — checked for every touched pool, §4). The standard
/// cost is the one on the date of the submission.
fn resolve_cfgs(pool_ids: &[i64], posted_at: DateTime<Utc>) -> HashMap<i64, PoolCfg> {
    if pool_ids.is_empty() {
        return HashMap::new();
    }
    let ids: Vec<i64> = pool_ids.to_vec();
    Spi::connect(|client| -> Result<HashMap<i64, PoolCfg>, pgrx::spi::Error> {
        let mut out = HashMap::new();
        let mut t = client.select(
            "SELECT p.id, p.method::text, p.provisional_basis::text, p.sku_id, p.location_id, \
                    m.receipt_debit, m.receipt_credit, \
                    m.transfer_debit, m.transfer_credit, \
                    m.build_debit, m.build_credit, \
                    m.scrap_debit, m.scrap_credit, \
                    m.adjustment_debit, m.adjustment_credit, \
                    m.revaluation_debit, m.revaluation_credit, \
                    m.variance_acct, \
                    standard_cost_at(p.sku_id, p.location_id, $2::timestamptz) \
               FROM pool p \
               LEFT JOIN posting_account_map m \
                 ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
              WHERE p.id = ANY($1::bigint[])",
            None,
            &[ids.into(), posted_at.to_rfc3339().into()],
        )?;
        while let Some(row) = t.next() {
            let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
            let method = match row.get::<String>(2)?.unwrap_or_default().as_str() {
                "fifo" => PoolMethod::Fifo,
                "lifo" => PoolMethod::Lifo,
                "wac" => PoolMethod::Wac,
                "std" => PoolMethod::Std,
                "specific" => PoolMethod::Specific,
                _ => continue, // unknown enum value — surfaces as UnknownPool
            };
            let basis = match row.get::<String>(3)?.unwrap_or_default().as_str() {
                "running_avg" => ProvisionalBasis::RunningAvg,
                "standard" => ProvisionalBasis::Standard,
                "last_purchase" => ProvisionalBasis::LastPurchase,
                other => bail(
                    PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                    format!("ledger_submit_trx: pool {pid} has unknown basis '{other}'"),
                ),
            };
            let sku_id: i64 = row.get::<i64>(4)?.unwrap_or(0);
            let location_id: i64 = row.get::<i64>(5)?.unwrap_or(0);
            // receipt_debit is NOT NULL in the table, so a NULL here means the
            // LEFT JOIN found no posting_account_map row.
            let accounts = match row.get::<i64>(6)? {
                Some(receipt_debit) => {
                    let g = |c: usize| -> i64 { row.get::<i64>(c).ok().flatten().unwrap_or(0) };
                    Some(PostingAccounts {
                        receipt: (receipt_debit, g(7)),
                        transfer: (g(8), g(9)),
                        build: (g(10), g(11)),
                        scrap: (g(12), g(13)),
                        adjustment: (g(14), g(15)),
                        revaluation: (g(16), g(17)),
                        variance: row.get::<i64>(18)?,
                    })
                }
                None => None,
            };
            let standard_cost: Option<i64> = row.get::<i64>(19)?;
            out.insert(
                pid,
                PoolCfg { method, basis, sku_id, location_id, accounts, standard_cost },
            );
        }
        Ok(out)
    })
    .unwrap_or_else(|e: pgrx::spi::Error| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_submit_trx: config resolution failed: {e}"),
        )
    })
}

/// The recalc and close protocols read committed state after they take a lock,
/// which needs a new snapshot per statement. Migration 0030 puts the same
/// check on direct writes.
pub(crate) fn require_read_committed(caller: &str) {
    let level = Spi::get_one::<String>("SELECT current_setting('transaction_isolation')");
    if matches!(level.ok().flatten().as_deref(), Some("repeatable read" | "serializable")) {
        bail(
            PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("IsolationLevel: {caller} requires READ COMMITTED"),
        );
    }
}

#[allow(unreachable_code)]
pub(crate) fn bail(code: PgSqlErrorCode, msg: String) -> ! {
    ereport!(ERROR, code, msg);
    unreachable!()
}
