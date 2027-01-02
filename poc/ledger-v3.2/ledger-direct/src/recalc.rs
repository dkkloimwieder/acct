//! `ledger_recalc_step` — one claim-driven recalc pass (design-v3.2 §5;
//! recalc-a/b/c/d).
//!
//! The recalc engine assigns the final cost of every FIFO, LIFO and average cost
//! depletion. The hot path posts each of them at an estimate: FIFO and LIFO at the
//! temporary cost of the pool's basis (design-v3.2 §3.2), and average cost at the
//! average in arrival order (§5.1b, §5.1c). Each call to
//! this function is one worker tick:
//!
//! 1. **Claim** ONE dirty pool from `recalc_queue` (`FOR UPDATE SKIP LOCKED`,
//!    oldest mark first — recalc-b D9). A pool that waits after a late entry is
//!    not claimed (`recalc_waiting`, design-v3.2 §5.3a). The queue-row lock is the per-pool
//!    exclusivity the serial fold requires (recalc-b §3); the settlement state
//!    is read AFTER the lock lands, on a fresh snapshot (`read_claim`).
//!    Std and specific pools are drained as free no-ops (the feed is
//!    method-agnostic; recalc-d D6).
//! 2. **Replay** the pool's physical events in R-1 `(posted_at, id)` order
//!    through `ledger_core::strict_fold` or
//!    `ledger_core::average_fold`. A clean pool replays incrementally from the
//!    persisted layers, or the persisted average cost stock, at
//!    `settled_through` (the live checkpoint — recalc-b D2/D4, O(new events)).
//!    A period weighted average replays from the start of its open range. A
//!    pool with a recost floor set (a backdated event, R-2), an open shortage
//!    or an unapplied adjustment (no checkpoint holds them), or no frontier yet
//!    makes a full replay. It starts at the stock that an earlier full replay
//!    saved at the closed frontier (`pool_closed_state`, design-v3.2 §5.1f), or
//!    else at the first entry. `cost_adjustment_line`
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
//!    `value_sum` (estimated net → authoritative net, recalc-d §6).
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
    average_fold, banker_div, find_transfer_circle, open_shortage, strict_fold, AverageEvent,
    AverageStock, DepletionCosting, LedgerError, LineType, PostingAccounts, Resume, StrictEvent,
    StrictLayer, TransferCircle, TransferEntry, Unapplied,
};
use pgrx::prelude::*;
use serde_json::json;

use crate::accounts;
use crate::ledger_error_map::raise_ledger_error;
use crate::submit::{bail, require_read_committed};

/// The claimed pool + its settlement state. Timestamps travel as Postgres text
/// (`::text` round-trips exactly through `::timestamptz`); the engine never
/// interprets them — ordering and comparison stay in SQL.
pub(crate) struct Claim {
    pub(crate) pool_id: i64,
    sku_id: i64,
    pub(crate) method: String,
    generation: i64,
    /// `settled_through`: the time and the id of the last entry in the published cost.
    settled: Option<(String, i64)>,
    floor_at: Option<String>,
    floor_id: Option<i64>,
    /// At `settled_through`, or at the start of its last range, the pool had a
    /// shortage or an unapplied adjustment, which no checkpoint holds.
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

/// The stock of a pool at one position in its stream, without a shortage or an
/// unapplied adjustment.
#[derive(Clone)]
enum PoolStock {
    /// FIFO/LIFO: the open layers, oldest first.
    Layers(Vec<StrictLayer>),
    Average(AverageStock),
}

/// Where a full replay starts, and the closed frontier that it can pass.
struct Baseline {
    /// The saved stock and its time. None = at the first entry.
    saved: Option<(String, PoolStock)>,
    /// The first instant after the closed periods. None = no closed period.
    closed_before: Option<String>,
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

impl Checkpoint {
    /// The stock that this fold ended with, if a stock can express it.
    fn stock(&self, costings: &[DepletionCosting]) -> Option<PoolStock> {
        if open_shortage(costings).0 != 0 {
            return None;
        }
        match self {
            Checkpoint::Layers(layers) => Some(PoolStock::Layers(layers.clone())),
            Checkpoint::Average(a) if a.unapplied.is_none() => Some(PoolStock::Average(a.stock)),
            Checkpoint::Average(_) => None,
        }
    }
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
    /// The full replay started at the saved stock of the closed frontier.
    pub(crate) from_closed_state: bool,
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
    /// Set when this pass stopped and wrote no cost, because the cost of the
    /// pool depends on a circle of transfers.
    pub(crate) circle: Option<TransferCircle>,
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
    /// As `PassOutcome::circle`.
    pub(crate) circle: Option<TransferCircle>,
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
    /// The value of a receipt or of a manual average cost adjustment, else 0.
    value: i128,
    /// A transfer receipt. The line records the value at submission, and `value` is
    /// its share of the shipment's latest cost.
    transfer_receipt: bool,
    /// A full replay: the entry is before the closed frontier.
    closed: bool,
    /// `average_range_start` of an average cost entry.
    range: Option<String>,
}

/// A depletion, or a transfer receipt with a new cost, whose generation-N rows
/// will be written this pass.
struct Pending {
    costing: DepletionCosting,
    /// A transfer receipt: its value enters the pool.
    inbound: bool,
    line_type: String,
    prior_unit_cost: i64,
    /// False when no authoritative cost exists yet; the prior is then the amount
    /// that the hot path posted.
    had_settlement: bool,
    prior_value: i128,
    /// Authoritative value − prior value, i128 against overflow.
    delta: i128,
}

impl Pending {
    /// The delta as a change of the pool's book value.
    fn book_delta(&self) -> i128 {
        if self.inbound { self.delta } else { -self.delta }
    }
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
        "from_closed_state": out.from_closed_state,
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
            "remedy": REOPEN_REMEDY,
        })),
        "circle": out.circle.as_ref().map(circle_json),
        "requeued": out.requeued,
    }))
}

pub(crate) fn circle_json(circle: &TransferCircle) -> serde_json::Value {
    json!({
        "pools": circle.pool_ids,
        "transfer_receipt_lines": circle.receipt_line_ids,
        "reason": "the cost of this pool depends on transfers that form a circle",
        "remedy": "give the item a shorter range or the moving average for this accounting \
                   period, or enter the receipt that is missing from a short pool",
    })
}

/// One serial fold + generation write for an already-claimed recalculated pool.
/// The caller holds the pool's `recalc_queue` row lock (the per-pool
/// exclusivity) for the rest of its transaction.
pub(crate) fn run_claimed_pass(claim: &Claim) -> PassOutcome {
    // R-2: any floor forces a full replay (the live checkpoint sits
    // at settled_through, which is always ABOVE the floor — recalc-b D4). A
    // pool that was short at the checkpoint also makes a full replay, because
    // the next receipt re-costs depletions below the frontier.
    let settled =
        claim.settled.clone().filter(|_| claim.floor_at.is_none() && !claim.incomplete);
    let full_replay = settled.is_none();
    let baseline = full_replay.then(|| read_baseline(claim));
    let from_closed_state = baseline.as_ref().is_some_and(|b| b.saved.is_some());
    let closed_before = baseline.as_ref().and_then(|b| b.closed_before.clone());
    let (scan_from, opening) = match (settled, &claim.resume) {
        (None, _) => match baseline.and_then(|b| b.saved) {
            // Every entry id is greater than 0.
            Some((at, stock)) => (ScanFrom::After(at, 0), stock),
            None => (ScanFrom::Opening, empty_stock(&claim.method)),
        },
        (Some(_), Some((at, stock))) => (ScanFrom::At(at.clone()), PoolStock::Average(*stock)),
        (Some((at, id)), None) if claim.method == "wac" => {
            (ScanFrom::After(at, id), PoolStock::Average(claim.stock))
        }
        (Some((at, id)), None) => {
            (ScanFrom::After(at, id), PoolStock::Layers(hydrate_layers(claim.pool_id)))
        }
    };
    let scanned = scan_events(claim.pool_id, &scan_from, closed_before.as_deref());

    // Only a new transfer receipt or a full replay can find a new circle or the
    // end of an old one.
    let search = full_replay || scanned.iter().any(|s| s.transfer_receipt);
    if search {
        if let Some(circle) = stop_at_circle(claim) {
            return PassOutcome {
                full_replay,
                from_closed_state,
                events: scanned.len(),
                settlements: 0,
                adjustments: 0,
                generation: claim.generation,
                floor_pending: claim.floor_at.is_some(),
                requeued: false,
                escalated: None,
                circle: Some(circle),
            };
        }
    }

    // A full replay that passes the closed frontier folds the two parts one after
    // the other, and the stock between them is what the next one can start with.
    let closed = scanned.partition_point(|s| s.closed);
    let (mut costings, mut checkpoint) = fold(&claim.method, opening.clone(), &scanned[..closed]);
    let closed_stock = if closed > 0 { checkpoint.stock(&costings) } else { None };
    if closed < scanned.len() {
        let start = if closed > 0 { closed_stock.clone() } else { Some(opening.clone()) };
        if let Some(start) = start {
            let (open_costings, open_checkpoint) = fold(&claim.method, start, &scanned[closed..]);
            costings.extend(open_costings);
            checkpoint = open_checkpoint;
        } else {
            (costings, checkpoint) = fold(&claim.method, opening, &scanned);
        }
    }

    let shortage = open_shortage(&costings);

    // Generation-delta write set: a depletion writes gen-N rows iff it has no
    // authoritative record yet (prior = what the hot path posted)
    // or its authoritative value moved (prior = the gen-N-1 authoritative).
    // A transfer receipt writes rows only if its value moved.
    let receipts: Vec<DepletionCosting> = scanned
        .iter()
        .filter(|s| s.transfer_receipt)
        .map(|s| DepletionCosting {
            depletion_trx_line_id: s.id,
            qty: s.qty,
            observed_unit_cost: s.unit_cost,
            authoritative_unit_cost: banker_div(s.value, s.qty),
            authoritative_value: s.value,
            uncovered_qty: 0,
            draws: Vec::new(),
        })
        .collect();
    let mut priors = load_priors(costings.iter().chain(&receipts));
    let line_types: HashMap<i64, &str> =
        scanned.iter().map(|s| (s.id, s.line_type.as_str())).collect();
    let mut pending: Vec<Pending> = Vec::new();
    let lines = costings.into_iter().map(|c| (c, false));
    for (c, inbound) in lines.chain(receipts.into_iter().map(|c| (c, true))) {
        let prior = priors.remove(&c.depletion_trx_line_id).unwrap_or_else(|| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!(
                    "ledger_recalc_step: entry {} has no journal row",
                    c.depletion_trx_line_id
                ),
            )
        });
        let delta = c.authoritative_value - prior.value;
        if delta != 0 || (!prior.settled && !inbound) {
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
                inbound,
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
            from_closed_state,
            events: scanned.len(),
            settlements: 0,
            adjustments: 0,
            generation: claim.generation,
            // What the settlement row actually holds — not a hopeful constant.
            floor_pending: claim.floor_at.is_some(),
            // The queue row is kept, so the pool remains dirty.
            requeued: true,
            escalated: Some(esc),
            circle: None,
        };
    }

    // Only after that check: every closed cost is equal to this replay, so a later
    // pass does not have to read it.
    if let (Some(at), Some(stock)) = (&closed_before, &closed_stock) {
        save_closed_state(claim.pool_id, at, stock);
    }

    let wrote = !pending.is_empty();
    let generation = claim.generation + i64::from(wrote);
    let mut adjustments = 0usize;
    if wrote {
        adjustments = write_generation(claim.pool_id, generation, &pending);
    }

    // The persisted layers ARE the next pass's checkpoint; bring them up to date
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
    let book_delta: i128 = pending.iter().map(Pending::book_delta).sum();
    if book_delta != 0 {
        reconcile_aggregate_value(claim.pool_id, book_delta);
    }
    let shipments: Vec<i64> = pending
        .iter()
        .filter(|p| p.delta != 0 && p.line_type == "transfer_shipment_line")
        .map(|p| p.costing.depletion_trx_line_id)
        .collect();
    let receivers = lock_receivers(claim.pool_id, &shipments);

    // New business-time frontier: the last scanned event, else the claimed one.
    let frontier: Option<(String, i64)> = scanned
        .last()
        .map(|s| (s.posted_at.clone(), s.id))
        .or_else(|| claim.settled.clone());

    let floor_pending = match &frontier {
        Some((at, id)) => settle(claim, generation, at, *id, shortage, &average),
        None => false, // nothing ever scanned and no frontier: pure no-op
    };
    // Both insert queue marks, so they run before `decide_queue` deletes one: the
    // feed can hold a mark that this pass waits for.
    recost_receivers(&shipments, &receivers);
    if search {
        // The entry that started this pass can be the one that ended a circle.
        retry_stopped_pools(claim.sku_id);
    }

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
    let scan_from = match scan_from {
        ScanFrom::Opening => None,
        ScanFrom::After(at, id) => Some((at, id)),
        // The entries between the start of the range and the old frontier are the
        // feed's.
        ScanFrom::At(_) => claim.settled.clone(),
    };
    let scanned_ids: Vec<i64> = scanned.iter().map(|s| s.id).collect();
    let requeued = decide_queue(claim.pool_id, &scan_from, &frontier, &scanned_ids, floor_pending);

    PassOutcome {
        full_replay,
        from_closed_state,
        events: scanned.len(),
        settlements: pending.len(),
        adjustments,
        generation,
        floor_pending,
        requeued,
        escalated: None,
        circle: None,
    }
}

fn empty_stock(method: &str) -> PoolStock {
    match method {
        "wac" => PoolStock::Average(AverageStock::default()),
        _ => PoolStock::Layers(Vec::new()),
    }
}

/// Cost a part of the pool's stream, from the stock before it.
fn fold(
    method: &str,
    opening: PoolStock,
    scanned: &[Scanned],
) -> (Vec<DepletionCosting>, Checkpoint) {
    match opening {
        PoolStock::Average(stock) => {
            let events: Vec<AverageEvent> = scanned
                .iter()
                .map(|s| AverageEvent {
                    trx_line_id: s.id,
                    qty: s.qty,
                    unit_cost: if s.qty < 0 { s.unit_cost } else { 0 },
                    value: s.value,
                    range: s.range.as_deref(),
                })
                .collect();
            let fold = average_fold(stock, &events);
            let resume = match fold.resume {
                Resume::Frontier => None,
                Resume::Range(start, stock) => Some((start.to_string(), stock)),
                // `read_claim` turns this into a full replay.
                Resume::Opening => Some(("-infinity".to_string(), AverageStock::default())),
            };
            let checkpoint =
                AverageCheckpoint { stock: fold.stock, resume, unapplied: fold.unapplied };
            (fold.costings, Checkpoint::Average(checkpoint))
        }
        PoolStock::Layers(layers) => {
            let events: Vec<StrictEvent> = scanned
                .iter()
                .map(|s| StrictEvent {
                    trx_line_id: s.id,
                    qty: s.qty,
                    unit_cost: if s.qty < 0 { s.unit_cost } else { 0 },
                    value: s.value,
                })
                .collect();
            let fold = strict_fold(method == "lifo", layers, &events);
            (fold.costings, Checkpoint::Layers(fold.layers))
        }
    }
}

/// Where a full replay of the claimed pool starts. A recost floor before the saved
/// stock asks for the closed entries too, so the replay then starts at the first
/// entry. The closed frontier cannot move during a pass: a close and a reopen hold
/// `lock_all_items`.
fn read_baseline(claim: &Claim) -> Baseline {
    Spi::connect_mut(|client| -> Result<Baseline, pgrx::spi::Error> {
        let row = client
            .update(
                "SELECT f.at::text, c.closed_before::text, c.layer_ids, c.qtys, c.layer_values \
                   FROM (SELECT (max(end_date) + 1)::timestamp AT TIME ZONE 'UTC' AS at \
                           FROM accounting_period WHERE state = 'closed') f \
                   LEFT JOIN pool_closed_state c \
                     ON c.pool_id = $1 \
                    AND ($2::timestamptz IS NULL OR $2::timestamptz >= c.closed_before)",
                None,
                &[claim.pool_id.into(), claim.floor_at.clone().into()],
            )?
            .first();
        let saved = match row.get::<String>(2)? {
            None => None,
            Some(at) => {
                let ids = row.get::<Vec<i64>>(3)?.expect("layer_ids NOT NULL");
                let qtys = row.get::<Vec<i64>>(4)?.expect("qtys NOT NULL");
                let values = row.get::<Vec<i64>>(5)?.expect("layer_values NOT NULL");
                let mut layers = ids.into_iter().zip(qtys).zip(values).map(
                    |((layer_id, qty), value)| StrictLayer { layer_id, qty, value: value.into() },
                );
                let stock = if claim.method == "wac" {
                    let l = layers.next().expect("an average cost stock is one element");
                    PoolStock::Average(AverageStock { qty: l.qty, value: l.value })
                } else {
                    PoolStock::Layers(layers.collect())
                };
                Some((at, stock))
            }
        };
        Ok(Baseline { saved, closed_before: row.get(1)? })
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: read of the closed state failed: {e}"),
        )
    })
}

/// Save the stock before the closed frontier `closed_before`. One row for each pool.
fn save_closed_state(pool_id: i64, closed_before: &str, stock: &PoolStock) {
    let layers = match stock {
        PoolStock::Layers(layers) => layers.clone(),
        PoolStock::Average(s) => vec![StrictLayer { layer_id: 0, qty: s.qty, value: s.value }],
    };
    let ids: Vec<i64> = layers.iter().map(|l| l.layer_id).collect();
    let qtys: Vec<i64> = layers.iter().map(|l| l.qty).collect();
    let values: Vec<i64> = layers.iter().map(|l| value_i64(l.value, pool_id)).collect();
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "INSERT INTO pool_closed_state \
                    (pool_id, closed_before, layer_ids, qtys, layer_values) \
             VALUES ($1, $2::timestamptz, $3, $4, $5) \
             ON CONFLICT (pool_id) DO UPDATE \
                SET closed_before = EXCLUDED.closed_before, layer_ids = EXCLUDED.layer_ids, \
                    qtys = EXCLUDED.qtys, layer_values = EXCLUDED.layer_values",
            None,
            &[
                pool_id.into(),
                closed_before.to_string().into(),
                ids.into(),
                qtys.into(),
                values.into(),
            ],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: save of the closed state failed: {e}"),
        )
    })
}

/// Look for a circle of transfers that the pool's cost depends on. If there is
/// one, record it in `pool_settlement` and take the pool out of the queue: the
/// pass must not publish a cost, and only a new entry or a new range can change
/// the result. Each of those queues the pool again.
fn stop_at_circle(claim: &Claim) -> Option<TransferCircle> {
    let run = |sql: &str, args: &[pgrx::datum::DatumWithOid<'_>]| {
        Spi::connect_mut(|client| client.update(sql, None, args).map(|_| ())).unwrap_or_else(|e| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_recalc_step: recording a transfer circle failed: {e}"),
            )
        })
    };
    let circle = find_circle(claim)?;
    // The settlement row comes before the queue row, as in the feed.
    run(
        "INSERT INTO pool_settlement (pool_id, circle_trx_line_id) VALUES ($1, $2) \
         ON CONFLICT (pool_id) DO UPDATE SET circle_trx_line_id = EXCLUDED.circle_trx_line_id",
        &[claim.pool_id.into(), circle.receipt_line_ids[0].into()],
    );
    // A feed mark that came before this delete was swallowed by our queue row, and
    // its entry is visible now. A later mark waits for this transaction. So the
    // second search sees every entry that has no mark of its own.
    drop_queue_row(claim.pool_id);
    let circle = find_circle(claim);
    if circle.is_none() {
        // The pass goes on, and `settle` clears the record.
        run("INSERT INTO recalc_queue (pool_id) VALUES ($1)", &[claim.pool_id.into()]);
    }
    circle
}

/// Read the open entries of the item's pools and search them. Closed entries have
/// a final cost, and a closed pool was not short, so they cannot be in a circle.
fn find_circle(claim: &Claim) -> Option<TransferCircle> {
    type Row = (i64, i64, i64, Option<String>, Option<i64>);
    let (opening, rows) = Spi::connect_mut(
        |client| -> Result<(HashMap<i64, i64>, Vec<Row>), pgrx::spi::Error> {
            let open_from = client
                .update(
                    "SELECT COALESCE((SELECT max(end_date) + 1 FROM accounting_period \
                                       WHERE state = 'closed')::timestamp AT TIME ZONE 'UTC', \
                                     '-infinity')::text",
                    None,
                    &[],
                )?
                .first()
                .get::<String>(1)?
                .expect("COALESCE is NOT NULL");
            let receives = client
                .update(
                    "SELECT EXISTS (SELECT 1 FROM trx_line \
                                     WHERE pool_id = $1 AND posted_at >= $2::timestamptz \
                                       AND shipment_line_id IS NOT NULL)",
                    None,
                    &[claim.pool_id.into(), open_from.clone().into()],
                )?
                .first()
                .get::<bool>(1)?
                .expect("EXISTS is NOT NULL");
            if !receives {
                return Ok(Default::default());
            }
            let pools: Vec<i64> = client
                .update(
                    "SELECT COALESCE(array_agg(p.id), '{}') FROM pool p \
                      WHERE p.sku_id = $1 \
                        AND EXISTS (SELECT 1 FROM trx_line t \
                                     WHERE t.pool_id = p.id AND t.posted_at >= $2::timestamptz \
                                       AND t.shipment_line_id IS NOT NULL)",
                    None,
                    &[claim.sku_id.into(), open_from.clone().into()],
                )?
                .first()
                .get::<Vec<i64>>(1)?
                .expect("COALESCE is NOT NULL");
            let mut opening = HashMap::new();
            let t = client.update(
                "SELECT pool_id, sum(qty)::bigint FROM trx_line \
                  WHERE pool_id = ANY($1) AND posted_at < $2::timestamptz \
                    AND line_type <> 'cost_adjustment_line' GROUP BY pool_id",
                None,
                &[pools.clone().into(), open_from.clone().into()],
            )?;
            for row in t {
                opening.insert(
                    row.get(1)?.expect("pool_id NOT NULL"),
                    row.get(2)?.expect("sum over a group is NOT NULL"),
                );
            }
            let t = client.update(
                "SELECT t.id, t.pool_id, t.qty, \
                        CASE WHEN r.ranged THEN average_range_start($3, t.posted_at)::text END, \
                        t.shipment_line_id \
                   FROM trx_line t \
                   CROSS JOIN (SELECT $4 = 'wac' AND EXISTS (SELECT 1 FROM average_cost_range \
                                                              WHERE sku_id = $3) AS ranged) r \
                  WHERE t.pool_id = ANY($1) AND t.posted_at >= $2::timestamptz AND t.qty <> 0 \
                    AND t.line_type <> 'cost_adjustment_line' \
                  ORDER BY t.posted_at, t.id",
                None,
                &[
                    pools.into(),
                    open_from.into(),
                    claim.sku_id.into(),
                    claim.method.clone().into(),
                ],
            )?;
            let mut rows: Vec<Row> = Vec::new();
            for row in t {
                rows.push((
                    row.get(1)?.expect("id NOT NULL"),
                    row.get(2)?.expect("pool_id NOT NULL"),
                    row.get(3)?.expect("qty NOT NULL"),
                    row.get(4)?,
                    row.get(5)?,
                ));
            }
            Ok((opening, rows))
        },
    )
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: reading the transfers of an item failed: {e}"),
        )
    });
    let entries: Vec<TransferEntry> = rows
        .iter()
        .map(|(id, pool, qty, range, shipment)| TransferEntry {
            trx_line_id: *id,
            pool_id: *pool,
            qty: *qty,
            range: range.as_deref(),
            shipment_line_id: *shipment,
        })
        .collect();
    find_transfer_circle(claim.pool_id, &opening, &entries)
}

/// Queue the pools of the item that stopped at a circle.
fn retry_stopped_pools(sku_id: i64) {
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "INSERT INTO recalc_queue (pool_id) \
             SELECT ps.pool_id FROM pool_settlement ps JOIN pool p ON p.id = ps.pool_id \
              WHERE p.sku_id = $1 AND ps.circle_trx_line_id IS NOT NULL \
              ORDER BY ps.pool_id \
             ON CONFLICT (pool_id) DO NOTHING",
            None,
            &[sku_id.into()],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: queueing the stopped pools failed: {e}"),
        )
    })
}

/// The pools that received any of these shipments. Locks their settlement rows
/// together with the pool's own row, in ascending order as the feed does.
fn lock_receivers(pool_id: i64, shipments: &[i64]) -> Vec<i64> {
    if shipments.is_empty() {
        return Vec::new();
    }
    Spi::connect_mut(|client| -> Result<Vec<i64>, pgrx::spi::Error> {
        let receivers = client
            .update(
                "SELECT COALESCE(array_agg(DISTINCT pool_id), '{}') FROM trx_line \
                  WHERE shipment_line_id = ANY($1)",
                None,
                &[shipments.to_vec().into()],
            )?
            .first()
            .get::<Vec<i64>>(1)?
            .expect("COALESCE is NOT NULL");
        if !receivers.is_empty() {
            let mut rows = receivers.clone();
            rows.push(pool_id);
            client.update("SELECT lock_average_settlements($1)", None, &[rows.into()])?;
        }
        Ok(receivers)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: locking the receiving pools failed: {e}"),
        )
    })
}

/// The cost of these shipments changed: make the engine cost their receipts
/// again, without a wait of their own: the shipment's pool already waited. The
/// item lock (`lock_item`) keeps every pass of a receiving pool out, so
/// no pass can miss the new cost. A receipt that commits later has no cost from
/// the engine yet, and its own feed mark queues its pool.
fn recost_receivers(shipments: &[i64], receivers: &[i64]) {
    if receivers.is_empty() {
        return;
    }
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "UPDATE pool_settlement ps \
                SET recost_floor_posted_at = r.posted_at, recost_floor_id = r.id \
               FROM (SELECT DISTINCT ON (pool_id) pool_id, posted_at, id FROM trx_line \
                      WHERE shipment_line_id = ANY($1) \
                      ORDER BY pool_id, posted_at, id) r \
              WHERE ps.pool_id = r.pool_id \
                AND (r.posted_at, r.id) <= (ps.settled_through_posted_at, ps.settled_through_id) \
                AND (ps.recost_floor_posted_at IS NULL \
                     OR (r.posted_at, r.id) < (ps.recost_floor_posted_at, ps.recost_floor_id))",
            None,
            &[shipments.to_vec().into()],
        )?;
        client.update(
            "INSERT INTO recalc_queue (pool_id) SELECT unnest($1) ON CONFLICT (pool_id) DO NOTHING",
            None,
            &[receivers.to_vec().into()],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: queueing the receiving pools failed: {e}"),
        )
    })
}

/// What an operator does about a halted pool.
pub(crate) const REOPEN_REMEDY: &str =
    "reopen the closed period with ledger_reopen_period(); see recalc_escalations";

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
            out.push((row.get::<i64>(1)?.expect("trx_line.id NOT NULL"), row.get::<i64>(2)?));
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
                // Only a report: a sum that does not fit must not stop the halt.
                (e.total_value_divergence.clamp(i64::MIN.into(), i64::MAX.into()) as i64).into(),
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
        t.next().map(|row| row.get::<i64>(1)).transpose()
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
            out.push((row.get::<i64>(1)?.expect("pool_id NOT NULL"), row.get::<i64>(2)?));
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
///
/// The caller holds `lock_item` or `lock_all_items`.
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
                 Costing cannot proceed; {REOPEN_REMEDY}",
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
            .expect("EXISTS is NOT NULL");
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
        raise_ledger_error(LedgerError::UnknownPool(pool_id))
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
        if out.circle.is_some() {
            stats.circle = out.circle;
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

/// Advisory keyspace of the item lock. A pass holds the lock of its item until its
/// transaction ends, so two locations of one item are never recalculated at the
/// same time. A pass changes the settlement state of the locations that received
/// its shipments, and no other pass may read or publish that state meanwhile.
const ITEM_LOCK_CLASS: i32 = 32023;

/// Advisory key that every pass holds shared and a close holds exclusively. A
/// close recalculates many items in one transaction. With one key it waits for
/// the workers only once, before it holds any row, and it needs no lock per item.
const ALL_ITEMS_LOCK: (i32, i32) = (32024, 0);

/// Wait until no other pass runs for the pool's item, and keep them out.
pub(crate) fn lock_item(pool_id: i64) {
    advisory(
        "SELECT pg_advisory_xact_lock_shared($1, $2), \
                (SELECT pg_advisory_xact_lock($3, hashint8(sku_id)) FROM pool WHERE id = $4)",
        &[
            ALL_ITEMS_LOCK.0.into(),
            ALL_ITEMS_LOCK.1.into(),
            ITEM_LOCK_CLASS.into(),
            pool_id.into(),
        ],
    );
}

/// Wait until no other pass runs, and keep them out.
pub(crate) fn lock_all_items() {
    advisory(
        "SELECT pg_advisory_xact_lock($1, $2)",
        &[ALL_ITEMS_LOCK.0.into(), ALL_ITEMS_LOCK.1.into()],
    );
}

fn advisory(sql: &str, args: &[pgrx::datum::DatumWithOid<'_>]) {
    Spi::connect_mut(|client| client.update(sql, None, args).map(|_| ())).unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("recalc item lock failed: {e}"))
    })
}

/// Claim the oldest-marked dirty pool whose item is free. The item lock comes
/// before the queue row, and a worker never waits for an item lock: it takes the
/// next pool. During a close it claims nothing.
///
/// The `FOR UPDATE SKIP LOCKED` row lock is the per-pool ownership for the rest of
/// the pass. The locking statement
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
        let free = client
            .update(
                "SELECT pg_try_advisory_xact_lock_shared($1, $2)",
                None,
                &[ALL_ITEMS_LOCK.0.into(), ALL_ITEMS_LOCK.1.into()],
            )?
            .first()
            .get::<bool>(1)?
            .expect("a lock function returns true or false");
        if !free {
            return Ok(None);
        }
        let mut gone: Vec<i64> = Vec::new();
        let pool_id = loop {
            // OFFSET 0 keeps the volatile lock call outside the sort, so the scan
            // stops at the first item that it can lock.
            //
            // Pools halted by an unresolved escalation are not claimed: their fold
            // is known to contradict a frozen period, so a pass could only
            // rediscover that and spin (acct-1vur.2b). `ledger_reopen_period`
            // clears the escalation. A pool that waits after a late entry is not
            // claimed either (`recalc_waiting`).
            let candidate = {
                let mut t = client.update(
                    "SELECT c.pool_id FROM ( \
                         SELECT q.pool_id, p.sku_id \
                           FROM recalc_queue q JOIN pool p ON p.id = q.pool_id \
                          WHERE q.pool_id <> ALL($1) \
                            AND NOT EXISTS (SELECT 1 FROM recalc_escalation e \
                                             WHERE e.pool_id = q.pool_id \
                                               AND e.resolved_at IS NULL) \
                            AND NOT EXISTS (SELECT 1 FROM recalc_waiting w \
                                             WHERE w.pool_id = q.pool_id) \
                          ORDER BY q.enqueued_at, q.pool_id OFFSET 0) c \
                      WHERE pg_try_advisory_xact_lock($2, hashint8(c.sku_id)) \
                      LIMIT 1",
                    None,
                    &[gone.clone().into(), ITEM_LOCK_CLASS.into()],
                )?;
                match t.next() {
                    Some(row) => row.get::<i64>(1)?.expect("recalc_queue.pool_id NOT NULL"),
                    None => return Ok(None),
                }
            };
            // The previous owner of the item can have deleted the row since the
            // statement above took its snapshot.
            let locked = client.update(
                "SELECT 1 FROM recalc_queue WHERE pool_id = $1 FOR UPDATE SKIP LOCKED",
                None,
                &[candidate.into()],
            )?;
            if !locked.is_empty() {
                break candidate;
            }
            gone.push(candidate);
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
                COALESCE(ps.short_qty, 0) > 0 OR ps.unapplied_trx_line_id IS NOT NULL \
                    OR COALESCE(ps.resume_at = '-infinity', false), \
                COALESCE(ps.settled_qty, 0), COALESCE(ps.settled_value, 0), \
                ps.resume_at::text, ps.resume_qty, ps.resume_value, p.sku_id \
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
        sku_id: row.get::<i64>(13)?.expect("pool.sku_id NOT NULL"),
        method: row.get::<String>(1)?.expect("pool.method NOT NULL"),
        generation: row.get::<i64>(2)?.expect("COALESCE is NOT NULL"),
        settled: match row.get::<String>(3)? {
            Some(at) => Some((at, row.get(4)?.expect("settled_through has a time and an id"))),
            None => None,
        },
        floor_at: row.get::<String>(5)?,
        floor_id: row.get::<i64>(6)?,
        incomplete: row.get::<bool>(7)?.expect("both sides are NOT NULL"),
        stock: AverageStock {
            qty: row.get::<i64>(8)?.expect("COALESCE is NOT NULL"),
            value: row.get::<i64>(9)?.expect("COALESCE is NOT NULL") as i128,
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
            "SELECT s.layer_id, s.qty, s.value_sum \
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
                value: row.get::<i64>(3)?.expect("pool_state.value_sum NOT NULL") as i128,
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
/// `(pool_id, posted_at, id)`. An entry before `closed_before` is marked `closed`.
fn scan_events(pool_id: i64, from: &ScanFrom, closed_before: Option<&str>) -> Vec<Scanned> {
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
                    CASE WHEN t.shipment_line_id IS NOT NULL THEN transfer_receipt_value(t.id) \
                         ELSE COALESCE(t.value_amount, 0) END, \
                    CASE WHEN r.sku_id IS NOT NULL \
                         THEN average_range_start(r.sku_id, t.posted_at)::text END, \
                    t.shipment_line_id IS NOT NULL, \
                    COALESCE(t.posted_at < $5::timestamptz, false) \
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
            &[
                pool_id.into(),
                after_at.into(),
                after_id.into(),
                at.into(),
                closed_before.map(str::to_string).into(),
            ],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push(Scanned {
                id: row.get::<i64>(1)?.expect("trx_line.id NOT NULL"),
                qty: row.get::<i64>(2)?.expect("trx_line.qty NOT NULL"),
                unit_cost: row.get::<i64>(3)?.expect("trx_line.unit_cost NOT NULL"),
                line_type: row.get::<String>(4)?.expect("trx_line.line_type NOT NULL"),
                posted_at: row.get::<String>(5)?.expect("trx_line.posted_at NOT NULL"),
                value: row.get::<i64>(6)?.expect("value NOT NULL") as i128,
                transfer_receipt: row.get::<bool>(8)?.expect("IS NOT NULL is NOT NULL"),
                range: row.get::<String>(7)?,
                closed: row.get::<bool>(9)?.expect("COALESCE is NOT NULL"),
            });
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_recalc_step: scan failed: {e}"))
    })
}

/// What the journal carries per depletion or transfer receipt: its
/// max-generation `cost_settlement` row, else the value of the receipt or the cost
/// leg of the depletion.
fn load_priors<'a>(costings: impl Iterator<Item = &'a DepletionCosting>) -> HashMap<i64, Prior> {
    let ids: Vec<i64> = costings.map(|c| c.depletion_trx_line_id).collect();
    if ids.is_empty() {
        return HashMap::new();
    }
    Spi::connect(|client| -> Result<HashMap<i64, Prior>, pgrx::spi::Error> {
        let mut out = HashMap::new();
        for (sql, settled) in [
            (
                "SELECT t.id, t.unit_cost, p.amount \
                   FROM trx_line t JOIN posting_line p ON p.trx_line_id = t.id \
                  WHERE t.id = ANY($1::bigint[])",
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
    let mut values = Vec::new();
    for p in pending {
        for d in &p.costing.draws {
            dep_ids.push(p.costing.depletion_trx_line_id);
            layer_ids.push(d.layer_trx_line_id);
            qtys.push(d.qty);
            values.push(value_i64(d.value, pool_id));
        }
    }

    let adjusted: Vec<&Pending> = pending.iter().filter(|p| p.delta != 0).collect();
    let accounts = if adjusted.is_empty() { None } else { Some(resolve_accounts(pool_id)) };

    Spi::connect_mut(|client| -> Result<usize, pgrx::spi::Error> {
        if !dep_ids.is_empty() {
            client.update(
                "INSERT INTO cost_layer_consumption \
                        (depletion_trx_line_id, layer_trx_line_id, recalc_generation, qty, value) \
                 SELECT u.d, u.l, $5, u.q, u.v \
                   FROM UNNEST($1::bigint[], $2::bigint[], $3::bigint[], $4::bigint[]) AS u(d, l, q, v)",
                None,
                &[
                    dep_ids.into(),
                    layer_ids.into(),
                    qtys.into(),
                    values.into(),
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
                // A transfer receipt is the other way round.
                let (debit, credit) = if (p.delta > 0) != p.inbound {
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
                            (if p.inbound { p.costing.qty } else { -p.costing.qty }).into(),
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

/// The posting accounts of a pool. Fails on a missing row, as the hot path does
/// (§3.7).
pub(crate) fn resolve_accounts(pool_id: i64) -> PostingAccounts {
    let sql = format!(
        "SELECT p.sku_id, p.location_id, {} \
           FROM pool p \
           LEFT JOIN posting_account_map m \
             ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
          WHERE p.id = $1",
        accounts::COLUMNS
    );
    Spi::connect(|client| -> Result<PostingAccounts, pgrx::spi::Error> {
        let Some(row) = client.select(&sql, None, &[pool_id.into()])?.next() else {
            raise_ledger_error(LedgerError::UnknownPool(pool_id))
        };
        match accounts::read(&row, 3)? {
            Some(accounts) => Ok(accounts),
            None => raise_ledger_error(LedgerError::MissingPostingAccounts {
                sku_id: row.get(1)?.expect("pool.sku_id NOT NULL"),
                location_id: row.get(2)?.expect("pool.location_id NOT NULL"),
            }),
        }
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: account resolution failed: {e}"),
        )
    })
}

/// The receipt-direction pair for a depletion's line_type text.
fn pair_for(accounts: &PostingAccounts, line_type: &str) -> (i64, i64) {
    match LineType::from_sql(line_type) {
        Some(lt) => accounts.pair_for(lt),
        None => bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_recalc_step: no account pair for line_type '{line_type}'"),
        ),
    }
}

/// Make the pool's layer rows equal to `layers`, and write only the rows that
/// differ. Correct for both replay shapes; only this engine writes FIFO/LIFO layer
/// rows, under the claim lock.
fn materialize_layers(pool_id: i64, layers: &[StrictLayer]) {
    let layer_ids: Vec<i64> = layers.iter().map(|l| l.layer_id).collect();
    let qtys: Vec<i64> = layers.iter().map(|l| l.qty).collect();
    let values: Vec<i64> = layers.iter().map(|l| value_i64(l.value, pool_id)).collect();
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "DELETE FROM pool_state \
              WHERE pool_id = $1 AND layer_id > 0 AND layer_id <> ALL($2::bigint[])",
            None,
            &[pool_id.into(), layer_ids.clone().into()],
        )?;
        if !layer_ids.is_empty() {
            client.update(
                "INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
                 SELECT $1, u.l, u.q, banker_div(u.v::numeric, u.q), u.v \
                   FROM UNNEST($2::bigint[], $3::bigint[], $4::bigint[]) AS u(l, q, v) \
                 ON CONFLICT (pool_id, layer_id) DO UPDATE \
                    SET qty = EXCLUDED.qty, unit_cost = EXCLUDED.unit_cost, \
                        value_sum = EXCLUDED.value_sum \
                  WHERE (pool_state.qty, pool_state.value_sum) \
                        IS DISTINCT FROM (EXCLUDED.qty, EXCLUDED.value_sum)",
                None,
                &[pool_id.into(), layer_ids.into(), qtys.into(), values.into()],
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
/// (estimated net → authoritative net, recalc-d §6). Single-statement
/// read-modify-write on the row's own lock — commutative with concurrent
/// hot-path appends. Mirrors the FL CTE conventions: numeric mid-expression,
/// derived average preserved while qty <= 0.
fn reconcile_aggregate_value(pool_id: i64, book_delta: i128) {
    let net = value_i64(book_delta, pool_id);
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "UPDATE pool_state \
                SET value_sum = (value_sum::numeric + $2::numeric)::bigint, \
                    unit_cost = CASE WHEN qty > 0 \
                                     THEN banker_div(value_sum::numeric + $2::numeric, qty) \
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
/// wins, and the surviving floor forces the next pass to re-cost. Its late entry
/// arrived during this pass, so its wait starts now. The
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
                 recost_wait_from = CASE \
                     WHEN pool_settlement.recost_floor_posted_at IS NOT DISTINCT FROM $5::timestamptz \
                      AND pool_settlement.recost_floor_id IS NOT DISTINCT FROM $6 \
                       OR pool_settlement.recost_wait_from IS NULL \
                     THEN NULL ELSE now() END, \
                 last_recalc_at = now(), \
                 short_qty = EXCLUDED.short_qty, \
                 short_value = EXCLUDED.short_value, \
                 settled_qty = EXCLUDED.settled_qty, \
                 settled_value = EXCLUDED.settled_value, \
                 resume_at = EXCLUDED.resume_at, \
                 resume_qty = EXCLUDED.resume_qty, \
                 resume_value = EXCLUDED.resume_value, \
                 unapplied_value = EXCLUDED.unapplied_value, \
                 unapplied_trx_line_id = EXCLUDED.unapplied_trx_line_id, \
                 circle_trx_line_id = NULL \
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
        let row = t.next().expect("an upsert returns its row");
        Ok(row.get::<bool>(1)?.expect("IS NOT NULL is never NULL"))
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
                        SET recost_floor_posted_at = $2::timestamptz, recost_floor_id = $3, \
                            recost_wait_from = CASE WHEN recost_floor_posted_at IS NULL \
                                                    THEN now() ELSE recost_wait_from END \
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
            .expect("count is NOT NULL");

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
