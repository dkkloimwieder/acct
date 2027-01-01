//! `ledger_recalc_step` — one claim-driven recalc pass (design-v3.2 §5;
//! recalc-a/b/c/d).
//!
//! The recalc engine assigns the final cost of every FIFO, LIFO and average cost
//! depletion. FIFO/LIFO hot-path appends record an observed provisional cost and
//! post no GL (alt C, design-v3.1 §16). An average cost issue posts an estimate
//! from the average in arrival order (design-v3.2 §5.1b, §5.1c). Each call to
//! this function is one worker tick:
//!
//! 1. **Claim** ONE dirty pool from `recalc_queue` (`FOR UPDATE SKIP LOCKED`,
//!    oldest mark first — recalc-b D9). The queue-row lock is the per-pool
//!    exclusivity the serial fold requires (recalc-b §3); the settlement state
//!    is read AFTER the lock lands, on a fresh snapshot (`read_claim`).
//!    Std and specific pools are drained as free no-ops (the feed is
//!    method-agnostic; recalc-d D6).
//! 2. **Replay** the pool's physical events in R-1 `(posted_at, id)` order
//!    through `ledger_core::{fifo,lifo}::strict_fold` or
//!    `ledger_core::average_fold`. A clean pool replays incrementally from the
//!    persisted layers, or the persisted average cost stock, at
//!    `settled_through` (the live checkpoint — recalc-b D2/D4, O(new events)).
//!    A period weighted average replays from the start of its open range. A
//!    pool with a recost floor set (a backdated event, R-2), an open shortage
//!    or an unapplied adjustment (no checkpoint holds them), or no frontier yet
//!    replays from opening (the oracle-equivalent correctness baseline; no
//!    historical checkpoints in v3.2 — recalc-c D11). `cost_adjustment_line`
//!    rows are the engine's own output and are never replay input.
//! 3. **Write generation N** (recalc-d §5, Model 1) in this same transaction:
//!    a `cost_settlement` + `cost_layer_consumption` row set per depletion
//!    that is newly costed or whose authoritative cost changed; ONE
//!    `cost_adjustment` trx wrapping a `cost_adjustment_line` + `posting_line`
//!    per nonzero delta (authoritative value − prior value), routed through the
//!    depletion's own operation pair from `posting_account_map` (swapped to
//!    depletion direction; a negative delta reverses). The journal row
//!    carries the depletion's own `posted_at`, so the correction lands in the
//!    period of the issue. The adjustment trx and line are stamped
//!    `posted_at = now()`, the time of the run, so their feed delivery can't
//!    lower the recost floor and loop the pool. Zero-delta passes write
//!    nothing and do not bump the generation (D6).
//! 4. **Materialize** the open layers (`pool_state.layer_id > 0`, the next
//!    pass's checkpoint) and fold the net GL delta into the aggregate row's
//!    `value_sum` (provisional net → authoritative net, recalc-d §6).
//! 5. **Settle**: advance `settled_through_*`, bump the generation iff
//!    anything was written, and clear the recost floor ONLY if it still equals
//!    the claimed value — a feed batch may have lowered it mid-pass, and that
//!    newer floor must survive for the next pass.
//! 6. **Queue decision** (final statements, freshest snapshot): drop the
//!    claim's queue row unless the floor survived, a fresh tail exists past
//!    the new frontier, or an unscanned mid-pass commit landed INSIDE the
//!    replayed range (that one lowers the floor ourselves — its feed mark hit
//!    our claim-locked row's DO NOTHING and its position is behind the new
//!    frontier, so nothing else would recover it). A kept row is re-stamped to
//!    the back of the line so a hot pool cannot starve its siblings. The same
//!    freshest-snapshot tail count resets the pool's backpressure counter
//!    (`recalc_backlog`) and applies the engage/release thresholds
//!    (recalc-c §5) — the engine owns release at the low-water mark.
//!
//! Crash safety: the whole pass is the caller's transaction. An abort leaves
//! the queue row, the floor, and generation N-1 untouched; the retry recomputes
//! the same deterministic pass (recalc-d §5).

use std::collections::HashMap;

use ledger_core::{
    average_fold, open_shortage, AverageEvent, AverageStock, DepletionCosting, Resume, StrictEvent,
    StrictLayer, Unapplied,
};
use pgrx::prelude::*;
use serde_json::json;

use crate::ledger_error_map;
use crate::submit::{bail, require_read_committed};
use ledger_spi_common::line_type::decode_line_type;

/// The claimed pool + its settlement state. Timestamps travel as Postgres text
/// (`::text` round-trips exactly through `::timestamptz`); the engine never
/// interprets them — ordering and comparison stay in SQL.
pub(crate) struct Claim {
    pub(crate) pool_id: i64,
    pub(crate) method: String,
    generation: i64,
    settled_at: Option<String>,
    settled_id: Option<i64>,
    floor_at: Option<String>,
    floor_id: Option<i64>,
    /// At `settled_through` the pool had a shortage or an unapplied adjustment,
    /// which no checkpoint holds.
    incomplete: bool,
    /// An average cost pool's stock at `settled_through`.
    stock: AverageStock,
    /// Set if the last range of an average cost pool is still open: the start of
    /// that range, and the stock that it opened with.
    resume: Option<(String, AverageStock)>,
}

/// The methods whose final cost this engine assigns. The SQL side of the same
/// list is `recalc_owns(pool_method)` (migration 0034).
pub(crate) fn recalculated(method: &str) -> bool {
    matches!(method, "fifo" | "lifo" | "wac")
}

/// What a pass leaves behind for the next incremental pass.
enum Checkpoint {
    /// FIFO/LIFO: the open layers, persisted in `pool_state`.
    Layers(Vec<StrictLayer>),
    /// Average cost, persisted in `pool_settlement`.
    Average(AverageCheckpoint),
}

#[derive(Default)]
struct AverageCheckpoint {
    /// The stock at the frontier.
    stock: AverageStock,
    resume: Option<(String, AverageStock)>,
    unapplied: Option<Unapplied>,
}

/// Where a pass starts to read the pool's stream.
enum ScanFrom {
    Opening,
    /// After this `(posted_at, id)`.
    After(String, i64),
    /// At this instant.
    At(String),
}

/// What the journal carries for a depletion before this pass.
struct Prior {
    unit_cost: i64,
    value: i128,
    settled: bool,
}

/// What one claimed pass did — the JSON-report fields of `ledger_recalc_step`,
/// shared with the targeted-drain callers (close / settle_pool).
pub(crate) struct PassOutcome {
    pub(crate) full_replay: bool,
    pub(crate) events: usize,
    pub(crate) settlements: usize,
    pub(crate) adjustments: usize,
    pub(crate) generation: i64,
    pub(crate) floor_pending: bool,
    pub(crate) requeued: bool,
    /// Set when this pass found its re-fold contradicting a closed period and
    /// halted the pool instead of writing (acct-1vur.2b). Carries the closed
    /// period id so the report names it.
    pub(crate) escalated: Option<Escalation>,
}

/// Accumulated stats of a synchronous drain-to-head.
#[derive(Default)]
pub(crate) struct DrainStats {
    pub(crate) passes: i64,
    pub(crate) settlements: i64,
    pub(crate) adjustments: i64,
    pub(crate) generation: i64,
    /// Set when a pass in this drain halted the pool. Without this the drain
    /// is indistinguishable from a clean one and callers report success on a
    /// pool that did nothing (acct-1vur.2b).
    pub(crate) escalated: Option<Escalation>,
}

/// Outcome of a targeted drain: std and specific pools have nothing to fold
/// (their hot path cost is final), everything else drains to head.
pub(crate) enum DrainOutcome {
    NonStrict { method: String },
    Drained(DrainStats),
}

/// A synchronous drain in one loop never quiesces this slowly except under a
/// livelock (e.g. sustained concurrent appends outpacing the fold); fail loud
/// rather than spin forever inside the caller's transaction.
const MAX_DRAIN_PASSES: i64 = 10_000;

/// One physical event from the R-1 ordered scan.
struct Scanned {
    id: i64,
    qty: i64,
    unit_cost: i64,
    line_type: String,
    posted_at: String,
    /// The value of a manual average cost adjustment, else 0.
    value: i64,
    /// `average_range_start` of an average cost entry.
    range: Option<String>,
}

/// A depletion whose generation-N rows will be written this pass.
struct Pending {
    costing: DepletionCosting,
    line_type: String,
    prior_unit_cost: i64,
    /// False when no authoritative cost exists yet; the prior is then the
    /// observed cost.
    had_settlement: bool,
    prior_value: i128,
    /// Authoritative value − prior value, i128 against overflow.
    delta: i128,
}

/// One recalc worker tick. Returns a JSONB report:
/// `{"claimed": false}` when the queue is empty; otherwise pool, method,
/// replay shape, and write counts. Loop it from N connections for N workers
/// (continuous cadence, recalc-c §3).
#[pg_extern]
fn ledger_recalc_step() -> pgrx::JsonB {
    require_read_committed("ledger_recalc_step");
    let Some(claim) = claim_next() else {
        return pgrx::JsonB(json!({"claimed": false}));
    };

    if !recalculated(&claim.method) {
        drop_queue_row(claim.pool_id);
        return pgrx::JsonB(json!({
            "claimed": true,
            "pool_id": claim.pool_id,
            "method": claim.method,
            "skipped": "non_strict_method",
        }));
    }

    let out = run_claimed_pass(&claim);
    pgrx::JsonB(json!({
        "claimed": true,
        "pool_id": claim.pool_id,
        "method": claim.method,
        "full_replay": out.full_replay,
        "events": out.events,
        "settlements_written": out.settlements,
        "adjustments_posted": out.adjustments,
        "generation": out.generation,
        "floor_pending": out.floor_pending,
        "escalated": out.escalated.as_ref().map(|e| json!({
            "pool_id": e.pool_id,
            "closed_period_id": e.closed_period_id,
            "depletion_trx_line_id": e.depletion_trx_line_id,
            "diverging_depletions": e.diverging_depletions,
            "reason": "recalc halted: re-fold contradicts frozen history",
            "remedy": "reopen the closed period (acct-1vur.9); see recalc_escalations",
        })),
        "requeued": out.requeued,
    }))
}

/// One serial fold + generation write for an already-claimed recalculated pool.
/// The caller holds the pool's `recalc_queue` row lock (the per-pool
/// exclusivity) for the rest of its transaction.
pub(crate) fn run_claimed_pass(claim: &Claim) -> PassOutcome {
    // R-2: any floor forces full-opening replay (the one live checkpoint sits
    // at settled_through, which is always ABOVE the floor — recalc-b D4). A
    // pool that was short at the checkpoint also replays from opening, because
    // the next receipt re-costs depletions below the frontier.
    let settled = match &claim.settled_at {
        Some(at) if claim.floor_at.is_none() && !claim.incomplete => {
            Some((at.clone(), claim.settled_id.unwrap_or(0)))
        }
        _ => None,
    };
    let full_replay = settled.is_none();
    let (scan_from, opening_stock) = match (settled, &claim.resume) {
        (None, _) => (ScanFrom::Opening, AverageStock::default()),
        (Some(_), Some((at, stock))) => (ScanFrom::At(at.clone()), *stock),
        (Some((at, id)), None) => (ScanFrom::After(at, id), claim.stock),
    };
    let scanned = scan_events(claim.pool_id, &scan_from);

    let (costings, checkpoint) = if claim.method == "wac" {
        let events: Vec<AverageEvent> = scanned
            .iter()
            .map(|s| AverageEvent {
                trx_line_id: s.id,
                qty: s.qty,
                unit_cost: s.unit_cost,
                value: s.value,
                range: s.range.as_deref(),
            })
            .collect();
        let fold = average_fold(opening_stock, &events);
        let resume = match fold.resume {
            Resume::Frontier => None,
            Resume::Range(start, stock) => Some((start.to_string(), stock)),
            Resume::Opening => Some(("-infinity".to_string(), AverageStock::default())),
        };
        let checkpoint =
            AverageCheckpoint { stock: fold.stock, resume, unapplied: fold.unapplied };
        (fold.costings, Checkpoint::Average(checkpoint))
    } else {
        let events: Vec<StrictEvent> = scanned
            .iter()
            .map(|s| StrictEvent { trx_line_id: s.id, qty: s.qty, unit_cost: s.unit_cost })
            .collect();
        let opening = if full_replay { Vec::new() } else { hydrate_layers(claim.pool_id) };
        let fold = match claim.method.as_str() {
            "fifo" => ledger_core::fifo::strict_fold(opening, &events),
            _ => ledger_core::lifo::strict_fold(opening, &events),
        };
        (fold.costings, Checkpoint::Layers(fold.layers))
    };

    let shortage = open_shortage(&costings);

    // Generation-delta write set: a depletion writes gen-N rows iff it has no
    // authoritative record yet (prior = what the hot path posted or observed)
    // or its authoritative value moved (prior = the gen-N-1 authoritative).
    let mut priors = load_priors(&costings);
    let line_types: HashMap<i64, &str> =
        scanned.iter().map(|s| (s.id, s.line_type.as_str())).collect();
    let mut pending: Vec<Pending> = Vec::new();
    for c in costings {
        let prior = priors.remove(&c.depletion_trx_line_id).unwrap_or(Prior {
            unit_cost: c.observed_unit_cost,
            value: c.observed_unit_cost as i128 * c.qty as i128,
            settled: false,
        });
        let delta = c.authoritative_value - prior.value;
        if !prior.settled || delta != 0 {
            let line_type = line_types
                .get(&c.depletion_trx_line_id)
                .map(|t| t.to_string())
                .unwrap_or_else(|| {
                    // Full replay re-costs depletions below the incremental
                    // window only when full_replay scanned them all.
                    bail(
                        PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                        format!(
                            "ledger_recalc_step: costed depletion {} missing from scan",
                            c.depletion_trx_line_id
                        ),
                    )
                });
            pending.push(Pending {
                costing: c,
                line_type,
                prior_unit_cost: prior.unit_cost,
                had_settlement: prior.settled,
                prior_value: prior.value,
                delta,
            });
        }
    }

    // (B) Correctness wins: a re-fold that contradicts a CLOSED period is a
    // real divergence, not something to absorb. Detect it BEFORE writing, so
    // nothing lands half-applied and the state is legible instead of an
    // anonymous 55000 retry loop. The 0024 guard stays the backstop for any
    // path that reaches the INSERT anyway.
    if let Some(esc) = detect_closed_period_divergence(claim.pool_id, &pending) {
        record_escalation(&esc);
        return PassOutcome {
            full_replay,
            events: scanned.len(),
            settlements: 0,
            adjustments: 0,
            generation: claim.generation,
            // What the settlement row actually holds — not a hopeful constant.
            floor_pending: claim.floor_at.is_some(),
            // The queue row is kept, so the pool remains dirty.
            requeued: true,
            escalated: Some(esc),
        };
    }

    let wrote = !pending.is_empty();
    let generation = claim.generation + i64::from(wrote);
    let mut adjustments = 0usize;
    if wrote {
        adjustments = write_generation(claim.pool_id, generation, &pending);
    }

    // The persisted layers ARE the next pass's checkpoint; rewrite them
    // whenever the replay advanced state. Only this engine writes FIFO/LIFO
    // layer rows, and the claim lock excludes sibling workers.
    let average = match checkpoint {
        Checkpoint::Layers(layers) => {
            if !scanned.is_empty() {
                materialize_layers(claim.pool_id, &layers);
            }
            AverageCheckpoint::default()
        }
        Checkpoint::Average(average) => average,
    };
    let net_delta: i128 = pending.iter().map(|p| p.delta).sum();
    if net_delta != 0 {
        reconcile_aggregate_value(claim.pool_id, net_delta);
    }

    // New business-time frontier: the last scanned event, else the claimed one.
    let frontier: Option<(String, i64)> = scanned
        .last()
        .map(|s| (s.posted_at.clone(), s.id))
        .or_else(|| claim.settled_at.clone().map(|at| (at, claim.settled_id.unwrap_or(0))));

    let floor_pending = match &frontier {
        Some((at, id)) => settle(claim, generation, at, *id, shortage, &average),
        None => false, // nothing ever scanned and no frontier: pure no-op
    };

    // Final statements, freshest snapshot: events past the new frontier keep
    // the pool dirty, and an unscanned event INSIDE the replayed range (one
    // that committed mid-pass — the feed compared it against the OLD frontier,
    // found it non-backdated, and its dirty mark hit our claim-locked row's
    // DO NOTHING) lowers the recost floor ourselves. Events committing after
    // this snapshot are the feed's: it locks the settlement row before it
    // computes floors, so it waits for this pass and compares against the
    // committed new frontier. Together with
    // the feed's floors-before-marks apply order this closes every
    // stranded-pool interleaving.
    let scan_from = if full_replay { None } else { claim.settled_at.clone().map(|at| (at, claim.settled_id.unwrap_or(0))) };
    let scanned_ids: Vec<i64> = scanned.iter().map(|s| s.id).collect();
    let requeued = decide_queue(claim.pool_id, &scan_from, &frontier, &scanned_ids, floor_pending);

    PassOutcome {
        full_replay,
        events: scanned.len(),
        settlements: pending.len(),
        adjustments,
        generation,
        floor_pending,
        requeued,
        escalated: None,
    }
}


/// One pool's re-fold contradicting a frozen period (acct-1vur.2b).
pub(crate) struct Escalation {
    pub(crate) pool_id: i64,
    /// NULL when the divergence is against the closed FRONTIER in a date
    /// range no period covers (0021 permits gaps).
    pub(crate) closed_period_id: Option<i64>,
    pub(crate) depletion_trx_line_id: i64,
    pub(crate) had_settlement: bool,
    pub(crate) frozen_unit_cost: i64,
    pub(crate) recomputed_unit_cost: i64,
    pub(crate) qty: i64,
    pub(crate) diverging_depletions: i64,
    pub(crate) total_value_divergence: i128,
}

/// Does any pending settlement target a depletion that 0024's guard would
/// reject — i.e. one inside a CLOSED period, or at/below the monotonic closed
/// frontier in a range no period covers?
///
/// This MIRRORS both arms of `period_guard_cost_settlement`. A detector
/// narrower than the guard is worse than none: the guard still rejects, but
/// with a raw SQLSTATE instead of a named, durable escalation.
///
/// The exemplar reported is the earliest GENUINELY divergent depletion in R-1
/// order — a first-time costing at exactly its observed cost is in `pending`
/// (is_new) but diverges from nothing, and naming it would render an
/// escalation whose two costs are equal. The aggregates alongside describe
/// the pool's whole exposure rather than that one line's.
fn detect_closed_period_divergence(pool_id: i64, pending: &[Pending]) -> Option<Escalation> {
    if pending.is_empty() {
        return None;
    }
    let ids: Vec<i64> = pending.iter().map(|p| p.costing.depletion_trx_line_id).collect();
    let frozen = Spi::connect_mut(|client| -> Result<Vec<(i64, Option<i64>)>, pgrx::spi::Error> {
        let mut t = client.update(
            "WITH frontier AS ( \
                 SELECT max((end_date + 1)::timestamp AT TIME ZONE 'UTC') AS at \
                   FROM accounting_period WHERE state = 'closed' \
             ) \
             SELECT t.id, \
                    (SELECT ap.id FROM accounting_period ap \
                      WHERE ap.state = 'closed' \
                        AND t.posted_at >= (ap.start_date::timestamp AT TIME ZONE 'UTC') \
                        AND t.posted_at <  ((ap.end_date + 1)::timestamp AT TIME ZONE 'UTC') \
                      LIMIT 1) \
               FROM trx_line t, frontier f \
              WHERE t.id = ANY($1) \
                AND (f.at IS NOT NULL AND t.posted_at < f.at) \
              ORDER BY t.posted_at, t.id",
            None,
            &[ids.clone().into()],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push((row.get::<i64>(1)?.unwrap_or(0), row.get::<i64>(2)?));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: closed-period divergence check failed: {e}"),
        )
    });
    if frozen.is_empty() {
        return None;
    }

    let affected: Vec<(&Pending, Option<i64>)> = frozen
        .iter()
        .filter_map(|(id, period)| {
            pending
                .iter()
                .find(|p| p.costing.depletion_trx_line_id == *id)
                .map(|p| (p, *period))
        })
        .collect();
    let diverging_depletions = affected.iter().filter(|(p, _)| p.delta != 0).count() as i64;
    let total_value_divergence: i128 = affected.iter().map(|(p, _)| p.delta).sum();

    // Earliest genuinely-divergent line; fall back to the earliest affected
    // one when every delta is zero (a first costing inside frozen history is
    // still a divergence from "never costed").
    let (p, period) = affected
        .iter()
        .find(|(p, _)| p.delta != 0)
        .copied()
        .unwrap_or(affected[0]);

    Some(Escalation {
        pool_id,
        closed_period_id: period,
        depletion_trx_line_id: p.costing.depletion_trx_line_id,
        had_settlement: p.had_settlement,
        frozen_unit_cost: p.prior_unit_cost,
        recomputed_unit_cost: p.costing.authoritative_unit_cost,
        qty: p.costing.qty,
        diverging_depletions,
        total_value_divergence,
    })
}

/// Record the escalation durably.
///
/// The queue row is KEPT and the recost floor LEFT SET: the pool genuinely
/// still needs re-folding, the registered gauges read it as dirty rather than
/// going quiet, and the documented "floor set ⇒ queue row exists" invariant
/// holds. `claim_next` is what stops the spin, by skipping halted pools.
///
/// Idempotent against the one-open-escalation partial unique index, and NOT
/// blocked by an earlier RESOLVED escalation on the same pool — a pool may
/// diverge again after a reopen, and that must record rather than halt
/// silently.
fn record_escalation(e: &Escalation) {
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "INSERT INTO recalc_escalation \
                 (pool_id, closed_period_id, depletion_trx_line_id, had_settlement, \
                  frozen_unit_cost, recomputed_unit_cost, qty, \
                  diverging_depletions, total_value_divergence) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
             ON CONFLICT (pool_id) WHERE resolved_at IS NULL DO NOTHING",
            None,
            &[
                e.pool_id.into(),
                e.closed_period_id.into(),
                e.depletion_trx_line_id.into(),
                e.had_settlement.into(),
                e.frozen_unit_cost.into(),
                e.recomputed_unit_cost.into(),
                e.qty.into(),
                e.diverging_depletions.into(),
                i64::try_from(e.total_value_divergence).unwrap_or(i64::MAX).into(),
            ],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: recording escalation failed: {e}"),
        )
    })
}

/// The closed period a pool is halted against, if it is halted at all.
/// `Some(None)` means halted against the frontier in an uncovered range.
pub(crate) fn halted_period(pool_id: i64) -> Option<Option<i64>> {
    Spi::connect_mut(|client| -> Result<Option<Option<i64>>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT closed_period_id FROM recalc_escalation \
              WHERE pool_id = $1 AND resolved_at IS NULL LIMIT 1",
            None,
            &[pool_id.into()],
        )?;
        Ok(t.next().map(|row| row.get::<i64>(1).ok().flatten()))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("halted check failed: {e}"))
    })
}

/// Pools halted by an unresolved escalation, for the close gate's report.
pub(crate) fn escalated_pools() -> Vec<(i64, Option<i64>)> {
    Spi::connect_mut(|client| -> Result<Vec<(i64, Option<i64>)>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT pool_id, closed_period_id FROM recalc_escalation \
              WHERE resolved_at IS NULL ORDER BY pool_id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push((row.get::<i64>(1)?.unwrap_or(0), row.get::<i64>(2)?));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("escalated pool read failed: {e}"),
        )
    })
}

/// Targeted, BLOCKING claim of one pool (the close / settle_pool path):
/// ensures the `recalc_queue` row exists, then locks it `FOR UPDATE` without
/// `SKIP LOCKED` — waiting out any engine worker that holds the claim. The
/// caller's transaction then owns the pool until commit; `SKIP LOCKED`
/// workers pass by. A blocked lock can wake to zero rows — the prior holder
/// deleted the row at commit — so the ensure-INSERT + lock loops until the
/// lock lands. A queue row created here for an already-clean pool is consumed
/// by the drain's queue decision (a free no-op pass). Re-claiming a row this
/// transaction already locked is free, so drain loops re-read the claim state
/// each iteration. The settlement state is read AFTER the lock (`read_claim`).
pub(crate) fn claim_pool(pool_id: i64) -> Claim {
    // A halted pool cannot be drained: its fold is known to contradict frozen
    // history, so the targeted claim refuses it by name rather than replaying
    // and rediscovering the same divergence (acct-1vur.2b). This is the choke
    // point both `ledger_settle_pool` and the close sweep go through.
    if let Some(period) = halted_period(pool_id) {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "RecalcHalted: pool {pool_id} is halted — its re-fold contradicts {}. \
                 Costing cannot proceed; repair requires reopening the period \
                 (acct-1vur.9). See recalc_escalations.",
                match period {
                    Some(p) => format!("closed period {p}"),
                    None => "frozen history below the closed-period frontier".to_string(),
                }
            ),
        );
    }
    Spi::connect_mut(|client| -> Result<Option<Claim>, pgrx::spi::Error> {
        let known = client
            .select("SELECT EXISTS (SELECT 1 FROM pool WHERE id = $1)", None, &[pool_id.into()])?
            .first()
            .get::<bool>(1)?
            .unwrap_or(false);
        if !known {
            return Ok(None);
        }
        loop {
            client.update(
                "INSERT INTO recalc_queue (pool_id) VALUES ($1) ON CONFLICT (pool_id) DO NOTHING",
                None,
                &[pool_id.into()],
            )?;
            let locked = client
                .update(
                    "SELECT pool_id FROM recalc_queue WHERE pool_id = $1 FOR UPDATE",
                    None,
                    &[pool_id.into()],
                )?
                .next()
                .is_some();
            if locked {
                return Ok(Some(read_claim(client, pool_id)?));
            }
        }
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("claim_pool: claim failed: {e}"))
    })
    .unwrap_or_else(|| {
        crate::ledger_error_map::raise_ledger_error(ledger_core::LedgerError::UnknownPool(pool_id));
        unreachable!()
    })
}

/// Drain one pool to its stream head synchronously (recalc-e §6/§7: the
/// `settle_pool` on-demand shape and the forced-close burst). Loops claimed
/// passes until the queue decision reports the pool clean — no surviving
/// floor, no tail past the frontier, no missed mid-pass commit.
pub(crate) fn drain_pool_to_head(pool_id: i64) -> DrainOutcome {
    let mut stats = DrainStats::default();
    loop {
        let claim = claim_pool(pool_id);
        if !recalculated(&claim.method) {
            drop_queue_row(pool_id);
            return DrainOutcome::NonStrict { method: claim.method };
        }
        stats.generation = claim.generation;
        let out = run_claimed_pass(&claim);
        stats.passes += 1;
        stats.settlements += out.settlements as i64;
        stats.adjustments += out.adjustments as i64;
        stats.generation = out.generation;
        // A halted pool keeps its queue row (so the gauges stay honest), so
        // the requeued check below would loop it to the pass cap. Stop here
        // and hand the escalation back — the caller must not report success.
        if out.escalated.is_some() {
            stats.escalated = out.escalated;
            return DrainOutcome::Drained(stats);
        }
        if !out.requeued {
            return DrainOutcome::Drained(stats);
        }
        if stats.passes >= MAX_DRAIN_PASSES {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("drain_pool_to_head: pool {pool_id} did not quiesce after {MAX_DRAIN_PASSES} passes"),
            );
        }
    }
}

/// Claim the oldest-marked dirty pool. The `FOR UPDATE SKIP LOCKED` row lock
/// is the per-pool ownership for the rest of the pass. The locking statement
/// touches ONLY `recalc_queue`: every generation writer commits under this
/// same queue-row lock, so `read_claim`'s post-lock read is guaranteed
/// current, whereas a `pool_settlement` join inside the locking statement can
/// surface an EvalPlanQual recheck row that pairs a concurrently re-stamped
/// queue tuple with statement-snapshot settlement state — a stale generation
/// and a stale still-set floor. `pool` and `pool_settlement` rows stay
/// unlocked throughout (the hot path locks pool rows for core-method
/// submissions, and the feed updates floors — neither may wait on a fold).
fn claim_next() -> Option<Claim> {
    Spi::connect_mut(|client| -> Result<Option<Claim>, pgrx::spi::Error> {
        let pool_id = {
            let mut t = client.update(
                // Pools halted by an unresolved escalation are not claimed:
                // their fold is known to contradict a frozen period, so a pass
                // could only rediscover that and spin (acct-1vur.2b). The
                // reopen workflow clears the escalation.
                "SELECT q.pool_id FROM recalc_queue q \
                  WHERE NOT EXISTS (SELECT 1 FROM recalc_escalation e \
                                     WHERE e.pool_id = q.pool_id \
                                       AND e.resolved_at IS NULL) \
                  ORDER BY q.enqueued_at, q.pool_id \
                    FOR UPDATE SKIP LOCKED \
                  LIMIT 1",
                None,
                &[],
            )?;
            match t.next() {
                Some(row) => row.get::<i64>(1)?.expect("recalc_queue.pool_id NOT NULL"),
                None => return Ok(None),
            }
        };
        Ok(Some(read_claim(client, pool_id)?))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_recalc_step: claim failed: {e}"))
    })
}

/// Read the settlement state of an already-locked queue row. Runs as a
/// mutable statement so it takes a fresh snapshot: the claim must observe
/// every generation write committed before the queue-row lock was granted.
fn read_claim(
    client: &mut pgrx::spi::SpiClient<'_>,
    pool_id: i64,
) -> Result<Claim, pgrx::spi::Error> {
    let mut t = client.update(
        "SELECT p.method::text, \
                COALESCE(ps.recalc_generation, 0), \
                ps.settled_through_posted_at::text, ps.settled_through_id, \
                ps.recost_floor_posted_at::text, ps.recost_floor_id, \
                COALESCE(ps.short_qty, 0) > 0 OR ps.unapplied_trx_line_id IS NOT NULL, \
                COALESCE(ps.settled_qty, 0), COALESCE(ps.settled_value, 0), \
                ps.resume_at::text, ps.resume_qty, ps.resume_value \
           FROM pool p \
           LEFT JOIN pool_settlement ps ON ps.pool_id = p.id \
          WHERE p.id = $1",
        None,
        &[pool_id.into()],
    )?;
    let row = t.next().unwrap_or_else(|| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("read_claim: queued pool {pool_id} missing from pool"),
        )
    });
    Ok(Claim {
        pool_id,
        method: row.get::<String>(1)?.expect("pool.method NOT NULL"),
        generation: row.get::<i64>(2)?.unwrap_or(0),
        settled_at: row.get::<String>(3)?,
        settled_id: row.get::<i64>(4)?,
        floor_at: row.get::<String>(5)?,
        floor_id: row.get::<i64>(6)?,
        incomplete: row.get::<bool>(7)?.unwrap_or(false),
        stock: AverageStock {
            qty: row.get::<i64>(8)?.unwrap_or(0),
            value: row.get::<i64>(9)?.unwrap_or(0) as i128,
        },
        resume: match row.get::<String>(10)? {
            Some(at) => Some((
                at,
                AverageStock {
                    qty: row.get::<i64>(11)?.expect("resume_qty NOT NULL"),
                    value: row.get::<i64>(12)?.expect("resume_value NOT NULL") as i128,
                },
            )),
            None => None,
        },
    })
}

pub(crate) fn drop_queue_row(pool_id: i64) {
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update("DELETE FROM recalc_queue WHERE pool_id = $1", None, &[pool_id.into()])?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: queue delete failed: {e}"),
        )
    })
}

/// The persisted checkpoint: open layers ordered by the business chronology of
/// the receipts that created them (`layer_id` = the receipt trx_line.id, so
/// the join recovers `(posted_at, id)` — a backdated receipt's layer sorts
/// where business time puts it, not where its id does).
fn hydrate_layers(pool_id: i64) -> Vec<StrictLayer> {
    Spi::connect(|client| -> Result<Vec<StrictLayer>, pgrx::spi::Error> {
        let mut t = client.select(
            "SELECT s.layer_id, s.qty, s.unit_cost \
               FROM pool_state s \
               JOIN trx_line t ON t.id = s.layer_id \
              WHERE s.pool_id = $1 AND s.layer_id > 0 \
              ORDER BY t.posted_at, t.id",
            None,
            &[pool_id.into()],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push(StrictLayer {
                layer_id: row.get::<i64>(1)?.expect("pool_state.layer_id NOT NULL"),
                qty: row.get::<i64>(2)?.expect("pool_state.qty NOT NULL"),
                unit_cost: row.get::<i64>(3)?.expect("pool_state.unit_cost NOT NULL"),
            });
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: layer hydration failed: {e}"),
        )
    })
}

/// R-1 ordered scan of the pool's physical events — index range scan on
/// `(pool_id, posted_at, id)`.
fn scan_events(pool_id: i64, from: &ScanFrom) -> Vec<Scanned> {
    let (after_at, after_id, at) = match from {
        ScanFrom::Opening => (None, None, None),
        ScanFrom::After(at, id) => (Some(at.clone()), Some(*id), None),
        ScanFrom::At(at) => (None, None, Some(at.clone())),
    };
    Spi::connect(|client| -> Result<Vec<Scanned>, pgrx::spi::Error> {
        let mut t = client.select(
            // The item's range rules matter only to an average cost pool, and
            // most items have none, so the lookup per entry is conditional.
            "SELECT t.id, t.qty, t.unit_cost, t.line_type::text, t.posted_at::text, \
                    COALESCE(t.value_amount, 0), \
                    CASE WHEN r.sku_id IS NOT NULL \
                         THEN average_range_start(r.sku_id, t.posted_at)::text END \
               FROM trx_line t \
               LEFT JOIN (SELECT p.sku_id FROM pool p \
                           WHERE p.id = $1 AND p.method = 'wac' \
                             AND EXISTS (SELECT 1 FROM average_cost_range a \
                                          WHERE a.sku_id = p.sku_id)) r ON true \
              WHERE t.pool_id = $1 \
                AND t.line_type <> 'cost_adjustment_line' \
                AND ($2::timestamptz IS NULL OR (t.posted_at, t.id) > ($2::timestamptz, $3)) \
                AND ($4::timestamptz IS NULL OR t.posted_at >= $4::timestamptz) \
              ORDER BY t.posted_at, t.id",
            None,
            &[pool_id.into(), after_at.into(), after_id.into(), at.into()],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push(Scanned {
                id: row.get::<i64>(1)?.expect("trx_line.id NOT NULL"),
                qty: row.get::<i64>(2)?.expect("trx_line.qty NOT NULL"),
                unit_cost: row.get::<i64>(3)?.expect("trx_line.unit_cost NOT NULL"),
                line_type: row.get::<String>(4)?.expect("trx_line.line_type NOT NULL"),
                posted_at: row.get::<String>(5)?.expect("trx_line.posted_at NOT NULL"),
                value: row.get::<i64>(6)?.expect("COALESCE is NOT NULL"),
                range: row.get::<String>(7)?,
            });
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_recalc_step: scan failed: {e}"))
    })
}

/// What the journal carries per depletion: its max-generation `cost_settlement`
/// row, else the cost leg that the hot path posted. A depletion with neither is
/// absent.
fn load_priors(costings: &[DepletionCosting]) -> HashMap<i64, Prior> {
    if costings.is_empty() {
        return HashMap::new();
    }
    let ids: Vec<i64> = costings.iter().map(|c| c.depletion_trx_line_id).collect();
    Spi::connect(|client| -> Result<HashMap<i64, Prior>, pgrx::spi::Error> {
        let mut out = HashMap::new();
        for (sql, settled) in [
            (
                "SELECT p.trx_line_id, t.unit_cost, p.amount \
                   FROM posting_line p JOIN trx_line t ON t.id = p.trx_line_id \
                  WHERE p.trx_line_id = ANY($1::bigint[]) \
                    AND p.event_type = 'inventory_depletion'",
                false,
            ),
            (
                "SELECT DISTINCT ON (depletion_trx_line_id) \
                        depletion_trx_line_id, authoritative_unit_cost, authoritative_value \
                   FROM cost_settlement \
                  WHERE depletion_trx_line_id = ANY($1::bigint[]) \
                  ORDER BY depletion_trx_line_id, recalc_generation DESC",
                true,
            ),
        ] {
            let mut t = client.select(sql, None, &[ids.clone().into()])?;
            while let Some(row) = t.next() {
                let id = row.get::<i64>(1)?.expect("trx_line id NOT NULL");
                let unit_cost = row.get::<i64>(2)?.expect("unit cost NOT NULL");
                let value = row.get::<i64>(3)?.expect("value NOT NULL") as i128;
                out.insert(id, Prior { unit_cost, value, settled });
            }
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: prior lookup failed: {e}"),
        )
    })
}

/// Write generation N: consumption linkage for every pending depletion, one
/// `cost_adjustment` trx + per-depletion `cost_adjustment_line`/`posting_line`
/// for the nonzero deltas, and the `cost_settlement` records. Returns the
/// number of GL adjustments posted.
fn write_generation(pool_id: i64, generation: i64, pending: &[Pending]) -> usize {
    // Consumption linkage (batch): only real layer draws — a fully-uncovered
    // depletion has none, and its settlement row stands alone (the observed
    // fallback is not a layer).
    let mut dep_ids = Vec::new();
    let mut layer_ids = Vec::new();
    let mut qtys = Vec::new();
    let mut costs = Vec::new();
    for p in pending {
        for d in &p.costing.draws {
            dep_ids.push(p.costing.depletion_trx_line_id);
            layer_ids.push(d.layer_trx_line_id);
            qtys.push(d.qty);
            costs.push(d.unit_cost);
        }
    }

    let adjusted: Vec<&Pending> = pending.iter().filter(|p| p.delta != 0).collect();
    let accounts = if adjusted.is_empty() { None } else { Some(resolve_accounts(pool_id)) };

    Spi::connect_mut(|client| -> Result<usize, pgrx::spi::Error> {
        if !dep_ids.is_empty() {
            client.update(
                "INSERT INTO cost_layer_consumption \
                        (depletion_trx_line_id, layer_trx_line_id, recalc_generation, qty, unit_cost) \
                 SELECT u.d, u.l, $5, u.q, u.c \
                   FROM UNNEST($1::bigint[], $2::bigint[], $3::bigint[], $4::bigint[]) AS u(d, l, q, c)",
                None,
                &[
                    dep_ids.into(),
                    layer_ids.into(),
                    qtys.into(),
                    costs.into(),
                    generation.into(),
                ],
            )?;
        }

        let mut adjustments = 0usize;
        if let Some(accounts) = &accounts {
            // One system trx wraps this pass's corrections. The trx and its
            // lines carry the time of the run: the feed delivers the lines,
            // which must not trigger a floor-lowering loop. The accounting date
            // is on the posting_line, which the feed does not publish.
            let trx_id: i64 = client
                .update(
                    "INSERT INTO trx (trx_type, source_id, posted_at) \
                     VALUES ('cost_adjustment', nextval('cost_adjustment_id_seq'), now()) \
                     RETURNING id",
                    None,
                    &[],
                )?
                .first()
                .get::<i64>(1)?
                .expect("trx insert returns id");

            for p in &adjusted {
                let amount = value_i64(p.delta.abs(), pool_id);
                // The depletion's own operation pair (stored in receipt
                // direction): a positive delta posts MORE of the depletion
                // (swap), a negative delta hands value back (as stored).
                let (rcv_debit, rcv_credit) = pair_for(accounts, &p.line_type);
                let (debit, credit) = if p.delta > 0 {
                    (rcv_credit, rcv_debit)
                } else {
                    (rcv_debit, rcv_credit)
                };
                let posting_line_id: i64 = client
                    .update(
                        "WITH tl AS ( \
                            INSERT INTO trx_line \
                                   (trx_id, pool_id, line_type, source_id, qty, unit_cost, \
                                    source_trx_line_id, posted_at) \
                            VALUES ($1, $2, 'cost_adjustment_line', NULL, $3, $4, $5, now()) \
                            RETURNING id \
                         ) \
                         INSERT INTO posting_line \
                                (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
                         SELECT tl.id, 'cost_adjustment', $6, $7, $8, issue.posted_at \
                           FROM tl, trx_line issue WHERE issue.id = $5 \
                         RETURNING id",
                        None,
                        &[
                            trx_id.into(),
                            pool_id.into(),
                            (-p.costing.qty).into(),
                            p.costing.authoritative_unit_cost.into(),
                            p.costing.depletion_trx_line_id.into(),
                            amount.into(),
                            debit.into(),
                            credit.into(),
                        ],
                    )?
                    .first()
                    .get::<i64>(1)?
                    .expect("posting_line insert returns id");

                client.update(
                    "INSERT INTO cost_settlement \
                            (depletion_trx_line_id, recalc_generation, authoritative_unit_cost, \
                             prior_unit_cost, adjustment_posting_line_id, \
                             authoritative_value, prior_value) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    None,
                    &[
                        p.costing.depletion_trx_line_id.into(),
                        generation.into(),
                        p.costing.authoritative_unit_cost.into(),
                        p.prior_unit_cost.into(),
                        posting_line_id.into(),
                        value_i64(p.costing.authoritative_value, pool_id).into(),
                        value_i64(p.prior_value, pool_id).into(),
                    ],
                )?;
                adjustments += 1;
            }
        }

        // Zero-delta settlements (first costing at exactly the observed cost):
        // the authoritative record with nothing to post.
        let zero: Vec<&Pending> = pending.iter().filter(|p| p.delta == 0).collect();
        if !zero.is_empty() {
            let d: Vec<i64> = zero.iter().map(|p| p.costing.depletion_trx_line_id).collect();
            let a: Vec<i64> = zero.iter().map(|p| p.costing.authoritative_unit_cost).collect();
            let pr: Vec<i64> = zero.iter().map(|p| p.prior_unit_cost).collect();
            let v: Vec<i64> =
                zero.iter().map(|p| value_i64(p.prior_value, pool_id)).collect();
            client.update(
                "INSERT INTO cost_settlement \
                        (depletion_trx_line_id, recalc_generation, authoritative_unit_cost, \
                         prior_unit_cost, adjustment_posting_line_id, \
                         authoritative_value, prior_value) \
                 SELECT u.d, $4, u.a, u.p, NULL, u.v, u.v \
                   FROM UNNEST($1::bigint[], $2::bigint[], $3::bigint[], $5::bigint[]) \
                        AS u(d, a, p, v)",
                None,
                &[d.into(), a.into(), pr.into(), generation.into(), v.into()],
            )?;
        }

        Ok(adjustments)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: generation write failed: {e}"),
        )
    })
}

fn value_i64(value: i128, pool_id: i64) -> i64 {
    i64::try_from(value).unwrap_or_else(|_| {
        bail(
            PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("ledger_recalc_step: value overflows bigint (pool {pool_id})"),
        )
    })
}

/// The pool's posting-account pairs (receipt direction per operation), from
/// `posting_account_map` on the pool's `(sku_id, location_id)`. Fail-loud on a
/// missing row — same posture as the hot path (§3.7).
pub(crate) fn resolve_accounts(pool_id: i64) -> ledger_core::PostingAccounts {
    let resolved = Spi::connect(
        |client| -> Result<Option<(i64, i64, Option<ledger_core::PostingAccounts>)>, pgrx::spi::Error> {
            let mut t = client.select(
                "SELECT p.sku_id, p.location_id, \
                        m.receipt_debit, m.receipt_credit, \
                        m.transfer_debit, m.transfer_credit, \
                        m.build_debit, m.build_credit, \
                        m.scrap_debit, m.scrap_credit, \
                        m.adjustment_debit, m.adjustment_credit, \
                        m.revaluation_debit, m.revaluation_credit, \
                        m.variance_acct \
                   FROM pool p \
                   LEFT JOIN posting_account_map m \
                     ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
                  WHERE p.id = $1",
                None,
                &[pool_id.into()],
            )?;
            Ok(match t.next() {
                Some(row) => {
                    let sku_id = row.get::<i64>(1)?.unwrap_or(0);
                    let location_id = row.get::<i64>(2)?.unwrap_or(0);
                    let accounts = match row.get::<i64>(3)? {
                        Some(receipt_debit) => {
                            let g = |c: usize| -> i64 { row.get::<i64>(c).ok().flatten().unwrap_or(0) };
                            Some(ledger_core::PostingAccounts {
                                receipt: (receipt_debit, g(4)),
                                transfer: (g(5), g(6)),
                                build: (g(7), g(8)),
                                scrap: (g(9), g(10)),
                                adjustment: (g(11), g(12)),
                                revaluation: (g(13), g(14)),
                                variance: row.get::<i64>(15)?,
                            })
                        }
                        None => None,
                    };
                    Some((sku_id, location_id, accounts))
                }
                None => None,
            })
        },
    )
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: account resolution failed: {e}"),
        )
    });

    match resolved {
        Some((_, _, Some(accounts))) => accounts,
        Some((sku_id, location_id, None)) => {
            ledger_error_map::raise_ledger_error(
                ledger_core::LedgerError::MissingPostingAccounts { sku_id, location_id },
            );
            unreachable!()
        }
        None => {
            ledger_error_map::raise_ledger_error(ledger_core::LedgerError::UnknownPool(pool_id));
            unreachable!()
        }
    }
}

/// The receipt-direction pair for a depletion's line_type text.
fn pair_for(accounts: &ledger_core::PostingAccounts, line_type: &str) -> (i64, i64) {
    match decode_line_type(line_type) {
        Some(lt) => accounts.pair_for(lt),
        None => bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: no account pair for line_type '{line_type}'"),
        ),
    }
}

/// Rewrite the pool's open-layer materialization wholesale. Correct for both
/// replay shapes; only this engine writes FIFO/LIFO layer rows, under the
/// claim lock.
fn materialize_layers(pool_id: i64, layers: &[StrictLayer]) {
    let layer_ids: Vec<i64> = layers.iter().map(|l| l.layer_id).collect();
    let qtys: Vec<i64> = layers.iter().map(|l| l.qty).collect();
    let costs: Vec<i64> = layers.iter().map(|l| l.unit_cost).collect();
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "DELETE FROM pool_state WHERE pool_id = $1 AND layer_id > 0",
            None,
            &[pool_id.into()],
        )?;
        if !layer_ids.is_empty() {
            client.update(
                "INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
                 SELECT $1, u.l, u.q, u.c, (u.q::numeric * u.c::numeric)::bigint \
                   FROM UNNEST($2::bigint[], $3::bigint[], $4::bigint[]) AS u(l, q, c)",
                None,
                &[pool_id.into(), layer_ids.into(), qtys.into(), costs.into()],
            )?;
        }
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: layer materialization failed: {e}"),
        )
    })
}

/// Fold this pass's net GL delta into the aggregate's `value_sum`
/// (provisional net → authoritative net, recalc-d §6). Single-statement
/// read-modify-write on the row's own lock — commutative with concurrent
/// hot-path appends. Mirrors the FL CTE conventions: numeric mid-expression,
/// derived average preserved while qty <= 0.
fn reconcile_aggregate_value(pool_id: i64, net_delta: i128) {
    let net = value_i64(net_delta, pool_id);
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "UPDATE pool_state \
                SET value_sum = (value_sum::numeric - $2::numeric)::bigint, \
                    unit_cost = CASE WHEN qty > 0 \
                                     THEN banker_div(value_sum::numeric - $2::numeric, qty) \
                                     ELSE unit_cost END \
              WHERE pool_id = $1 AND layer_id = 0",
            None,
            &[pool_id.into(), net.into()],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: aggregate reconciliation failed: {e}"),
        )
    })
}

/// Advance the settlement row: generation (bumped iff the pass wrote),
/// `settled_through_*` to the new frontier, and the recost floor cleared ONLY
/// if it still equals the claimed value — a feed batch lowering it mid-pass
/// wins, and the surviving floor forces the next pass to re-cost. The
/// generation write is clamped monotonic (`GREATEST`): committed generations
/// are load-bearing for `cost_layer_consumption`'s primary key, so no pass may
/// ever lower one; a no-op pass writes its claimed generation back unchanged
/// (`GREATEST(g, g) = g` — D6 preserved). `open_shortage` is the fold's
/// (quantity, temporary value) still short at the frontier, and `average` is an
/// average cost pool's checkpoint. Returns whether a floor is still pending
/// after this settle.
fn settle(
    claim: &Claim,
    generation: i64,
    frontier_at: &str,
    frontier_id: i64,
    open_shortage: (i64, i128),
    average: &AverageCheckpoint,
) -> bool {
    let (short_qty, short_value) = open_shortage;
    let short_value = value_i64(short_value, claim.pool_id);
    let (resume_at, resume) = match &average.resume {
        Some((at, stock)) => (Some(at.clone()), *stock),
        None => (None, AverageStock::default()),
    };
    let unapplied_value = average.unapplied.map_or(0, |u| value_i64(u.value, claim.pool_id));
    Spi::connect_mut(|client| -> Result<bool, pgrx::spi::Error> {
        let mut t = client.update(
            "INSERT INTO pool_settlement \
                    (pool_id, recalc_generation, settled_through_posted_at, settled_through_id, \
                     last_recalc_at, short_qty, short_value, settled_qty, settled_value, \
                     resume_at, resume_qty, resume_value, \
                     unapplied_value, unapplied_trx_line_id) \
             VALUES ($1, $2, $3::timestamptz, $4, now(), $7, $8, $9, $10, \
                     $11::timestamptz, $12, $13, $14, $15) \
             ON CONFLICT (pool_id) DO UPDATE SET \
                 recalc_generation = GREATEST(pool_settlement.recalc_generation, \
                                              EXCLUDED.recalc_generation), \
                 settled_through_posted_at = EXCLUDED.settled_through_posted_at, \
                 settled_through_id = EXCLUDED.settled_through_id, \
                 recost_floor_posted_at = CASE \
                     WHEN pool_settlement.recost_floor_posted_at IS NOT DISTINCT FROM $5::timestamptz \
                      AND pool_settlement.recost_floor_id IS NOT DISTINCT FROM $6 \
                     THEN NULL ELSE pool_settlement.recost_floor_posted_at END, \
                 recost_floor_id = CASE \
                     WHEN pool_settlement.recost_floor_posted_at IS NOT DISTINCT FROM $5::timestamptz \
                      AND pool_settlement.recost_floor_id IS NOT DISTINCT FROM $6 \
                     THEN NULL ELSE pool_settlement.recost_floor_id END, \
                 last_recalc_at = now(), \
                 short_qty = EXCLUDED.short_qty, \
                 short_value = EXCLUDED.short_value, \
                 settled_qty = EXCLUDED.settled_qty, \
                 settled_value = EXCLUDED.settled_value, \
                 resume_at = EXCLUDED.resume_at, \
                 resume_qty = EXCLUDED.resume_qty, \
                 resume_value = EXCLUDED.resume_value, \
                 unapplied_value = EXCLUDED.unapplied_value, \
                 unapplied_trx_line_id = EXCLUDED.unapplied_trx_line_id \
             RETURNING recost_floor_posted_at IS NOT NULL",
            None,
            &[
                claim.pool_id.into(),
                generation.into(),
                frontier_at.to_string().into(),
                frontier_id.into(),
                claim.floor_at.clone().into(),
                claim.floor_id.into(),
                short_qty.into(),
                short_value.into(),
                average.stock.qty.into(),
                value_i64(average.stock.value, claim.pool_id).into(),
                resume_at.into(),
                resume.qty.into(),
                value_i64(resume.value, claim.pool_id).into(),
                unapplied_value.into(),
                average.unapplied.map(|u| u.trx_line_id).into(),
            ],
        )?;
        Ok(t.next().and_then(|row| row.get::<bool>(1).ok().flatten()).unwrap_or(false))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_recalc_step: settle failed: {e}"))
    })
}

/// Keep the queue row iff work remains: a surviving floor, physical events
/// past the new frontier (on the freshest snapshot), or an unscanned event
/// inside the replayed range `(scan_from, frontier]` — a mid-pass commit whose
/// feed mark our claim lock swallowed; that one also lowers the recost floor
/// (guarded min) so the next pass replays past it. A kept row is re-stamped to
/// the back of the line; otherwise the mark is consumed.
///
/// The same freshest-snapshot tail count drives the backpressure counter
/// (recalc-c §5): every pass RESETS `recalc_backlog.pending_events` to the
/// exact committed tail above the new frontier, wiping any feed-lag skew in
/// the feed's mark-time increments so the counter never drifts. The reset
/// writer then applies both thresholds to the value it just wrote — engage at
/// the bound (a reset that lands over the bound must not cross silently) and
/// release at the low-water mark (the engine owns release: it is the side
/// that observes drain).
fn decide_queue(
    pool_id: i64,
    scan_from: &Option<(String, i64)>,
    frontier: &Option<(String, i64)>,
    scanned_ids: &[i64],
    floor_pending: bool,
) -> bool {
    let (from_at, from_id): (Option<String>, Option<i64>) = match scan_from {
        Some((at, id)) => (Some(at.clone()), Some(*id)),
        None => (None, None),
    };
    let (f_at, f_id): (Option<String>, Option<i64>) = match frontier {
        Some((at, id)) => (Some(at.clone()), Some(*id)),
        None => (None, None),
    };
    let ids: Vec<i64> = scanned_ids.to_vec();
    Spi::connect_mut(|client| -> Result<bool, pgrx::spi::Error> {
        let mut missed = false;
        if frontier.is_some() {
            let mut t = client.select(
                "SELECT t.posted_at::text, t.id \
                   FROM trx_line t \
                  WHERE t.pool_id = $1 \
                    AND t.line_type <> 'cost_adjustment_line' \
                    AND ($2::timestamptz IS NULL \
                         OR (t.posted_at, t.id) > ($2::timestamptz, $3)) \
                    AND (t.posted_at, t.id) <= ($4::timestamptz, $5) \
                    AND NOT (t.id = ANY($6::bigint[])) \
                  ORDER BY t.posted_at, t.id \
                  LIMIT 1",
                None,
                &[
                    pool_id.into(),
                    from_at.clone().into(),
                    from_id.into(),
                    f_at.clone().into(),
                    f_id.into(),
                    ids.into(),
                ],
            )?;
            if let Some(row) = t.next() {
                let at: String = row.get::<String>(1)?.expect("posted_at NOT NULL");
                let id: i64 = row.get::<i64>(2)?.expect("id NOT NULL");
                client.update(
                    "UPDATE pool_settlement \
                        SET recost_floor_posted_at = $2::timestamptz, recost_floor_id = $3 \
                      WHERE pool_id = $1 \
                        AND (recost_floor_posted_at IS NULL \
                             OR ($2::timestamptz, $3) \
                                < (recost_floor_posted_at, recost_floor_id))",
                    None,
                    &[pool_id.into(), at.into(), id.into()],
                )?;
                missed = true;
            }
        }

        // A count rather than an existence probe: the tail count doubles as
        // the backpressure counter reset below. The counted rows sit above
        // the new frontier — mid-pass arrivals — so the index-only count is
        // bounded by the arrival rate over one pass, not the stream depth.
        let tail_count: i64 = client
            .select(
                "SELECT count(*) FROM trx_line t \
                  WHERE t.pool_id = $1 \
                    AND t.line_type <> 'cost_adjustment_line' \
                    AND ($2::timestamptz IS NULL \
                         OR (t.posted_at, t.id) > ($2::timestamptz, $3))",
                None,
                &[pool_id.into(), f_at.into(), f_id.into()],
            )?
            .first()
            .get::<i64>(1)?
            .unwrap_or(0);

        // Backpressure counter reset + threshold application (recalc-c §5).
        // Runs at the pass tail so the counter row's lock is held only for the
        // settle-to-commit window — a concurrent feed batch's increment blocks
        // at most that long, never for the fold.
        client.update(
            "INSERT INTO recalc_backlog (pool_id, pending_events) VALUES ($1, $2) \
             ON CONFLICT (pool_id) DO UPDATE \
                 SET pending_events = EXCLUDED.pending_events",
            None,
            &[pool_id.into(), tail_count.into()],
        )?;
        // The method filter is a local guard: only recalculated pools reach
        // this code today, but an engaged pool the engine never settles
        // could not be released, so the invariant must not depend on the
        // callers' dispatch.
        client.update(
            "INSERT INTO recalc_backpressure (pool_id, engage_events) \
             SELECT $1, $2::bigint FROM recalc_backpressure_config c \
              WHERE $2::bigint >= c.bound_events \
                AND EXISTS (SELECT 1 FROM pool p \
                             WHERE p.id = $1 AND recalc_owns(p.method)) \
             ON CONFLICT (pool_id) DO NOTHING",
            None,
            &[pool_id.into(), tail_count.into()],
        )?;
        client.update(
            "DELETE FROM recalc_backpressure bp \
              USING recalc_backpressure_config c \
              WHERE bp.pool_id = $1 AND $2::bigint <= c.low_water",
            None,
            &[pool_id.into(), tail_count.into()],
        )?;

        if floor_pending || tail_count > 0 || missed {
            client.update(
                "UPDATE recalc_queue SET enqueued_at = now() WHERE pool_id = $1",
                None,
                &[pool_id.into()],
            )?;
            Ok(true)
        } else {
            client.update(
                "DELETE FROM recalc_queue WHERE pool_id = $1",
                None,
                &[pool_id.into()],
            )?;
            Ok(false)
        }
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: queue decision failed: {e}"),
        )
    })
}
