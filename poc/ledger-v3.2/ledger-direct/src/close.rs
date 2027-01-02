//! `ledger_close_period` / `ledger_settle_pool` — close-time finalize
//! (design-v3.2 §7; recalc-e).
//!
//! The mid-period journal holds estimates for FIFO, LIFO and average cost; recalc's
//! authoritative valuation lands continuously and close is a consistency gate
//! plus a finalize stamp, not an adjustment storm (recalc-e §1). Each call of
//! `ledger_close_period(period_id, actor, force)` is one transaction, and a close
//! takes two or more calls. The caller calls again while the report has the state
//! `closing`. The field `step` of the report names the step that ended the call:
//!
//! - `pending` — the first call only makes the period pending close (`closing`).
//!   Other sessions see that after the commit. From then on, a caller cannot
//!   submit an entry with a date in or before the period (0046). The transition
//!   waits for the entries that are being saved at that time.
//! - `queue` — the call posted the entries of the period that were waiting in
//!   `ledger_inbox`. The feed must deliver them before the gate can pass. No
//!   entry can follow them, so the queue has no entry of this period after that.
//! - `gate` — the gate did not pass.
//! - `close` — the last steps failed. `error` has the message.
//!
//! If a person must correct something first, the period goes back to `open`, so
//! that it takes entries again. The cases are an entry that the ledger cannot
//! post, negative stock, a halted pool, a circle of transfers, and every error of
//! the last steps. A lag of the feed or of the engine leaves the period
//! `closing`, and `ledger_cancel_close()` ends the wait.
//!
//! The steps of a call that closes:
//!
//! 1. **Closer mutex** — advisory `(32021, 0)` exclusive serializes every
//!    close and every reopen. Re-closing a closed period returns an
//!    `already_closed` no-op report (idempotent). Periods close in
//!    `start_date` order: an earlier still-open period fails loud — closing
//!    out of order would let a backdate into the open earlier period re-cost
//!    this period's depletions and wedge the engine against the settlement
//!    guard (0017).
//! 2. **Recalc-drain gate** (recalc-e §3, (c)'s G2a scoped to the period):
//!    over recalculated pools (fifo, lifo, wac) with physical activity at or before the period
//!    end, no unsettled physical event ≤ end-of-period and no recost floor
//!    ≤ end-of-period. Gate fail without `force` returns the
//!    per-pool lag + the G2b gross-value magnitude so no forced close is
//!    silent (recalc-e §6); the caller re-invokes.
//! 3. **Drain + sweep** (recalc-e §5/§6). Force never SKIPS the fold — an
//!    estimate must not get into a closed period, so force means the close pays
//!    the remainder synchronously. It waives only the drain arm's refusal; the
//!    feed-currency and halt arms stand regardless. Every gate-scoped pool is
//!    swept: claim its queue row (per-pool exclusivity, waiting out workers),
//!    lock its aggregate row (every hot-path FL statement updates the
//!    aggregate first, so no physical event can commit on a swept pool until
//!    this transaction resolves), drain to stream head, then true the
//!    aggregate: `value_sum := Σ open-layer value − open shortage value` in
//!    one statement whose `RETURNING old` yields the residue. All
//!    values are exact, so it is 0 unless the book value is wrong. It posts
//!    as a single zero-qty `cost_adjustment_line` + `posting_line` against
//!    `posting_account_map.variance_acct` (NULL ⇒ `MissingVarianceAccount`,
//!    fail loud). The residue is only defined at full settlement, which is
//!    why the sweep drains to head even when the period-scoped gate passed
//!    (an unsettled next-period tail's provisional value is not separable
//!    from the residue).
//! 4. **Fence + re-check + stamp** (the gate-to-stamp race, closed by
//!    protocol with the admission trigger): take advisory `(32022, 0)` — the
//!    global sentinel every physical insert holds the shared side of, which
//!    is what interlocks a backdate into a date NO period covers (0022) —
//!    then `(32022, period_id)`
//!    exclusive — this waits out every in-flight insert into the period
//!    (their triggers hold the shared side) and blocks new ones — then
//!    re-run the gate on a fresh snapshot. Stragglers that committed before
//!    the fence can only be on pools this call has not already swept (swept
//!    pools' aggregate rows are held), so one more drain+sweep round
//!    converges; nothing new can land while the fence is held. Then stamp
//!    `closed_at`/`closed_by`, `state → closed`, and commit. Finalize is
//!    stamp-only: the finalized valuation IS the max-generation
//!    `cost_settlement` row per in-period depletion, frozen by 0017
//!    (PeriodClosed, SQLSTATE 55000).
//!
//! Deadlock posture: the common case is clean. Both sides take pool aggregate
//! rows before the fence and the sentinel before any per-period key, so the
//! orders agree. The residual is the straggler sweep inside the re-check loop,
//! which takes an aggregate row while already holding the fence: a submission
//! holding that aggregate and waiting on the fence deadlocks against it.
//! Postgres' detector aborts one side, immutability is never violated, and
//! either retry converges (the submission finds the period closed, or the
//! frontier raised, and is rejected). 0022's sentinel widens which submissions
//! can enter that race — previously only ones backdating into the closing
//! period, now any physical insert — without changing its shape or outcome.
//!
//! Feed currency is ENFORCED, not assumed (0020). The drain gate reads
//! `pool_settlement` — floors and frontiers only the FEED maintains — and
//! measures lag as events strictly above the settled frontier. An event
//! backdated BELOW that frontier, committed but not yet delivered by the slot,
//! contributes to neither signal: it would pass a blind gate, be stamped at an
//! immutably wrong valuation, have its whole value misbooked to variance by
//! the residue sweep (the aggregate carries it, the layers do not), and then
//! wedge the pool permanently once the late delivery dropped a recost floor
//! below the closed boundary and 0017's settlement guard began rejecting every
//! engine pass. So the gate now carries a **feed-currency leg**: with
//! `close_gate_config.feed_required` (default TRUE), a present,
//! non-invalidated `ledger_feed` slot whose `confirmed_flush_lsn` has reached
//! the WAL position captured at gate entry — under recalc-c D8 that cursor is
//! the delivered-and-applied position, so reaching it means every event
//! committed before this close is in the dirty set. A second check under the
//! `(32022)` fence catches anything that lands in the period mid-close.
//! `feed_lag_bytes` (G1) stays in the report as the diagnostic.
//!
//! Force does NOT bypass this leg. Three of the four gate arms are force-proof —
//! this feed-currency leg, the halt arm (an unresolved `recalc_escalation` on
//! a gate-scoped pool), and the negative-inventory arm (a pool of any method
//! below zero at the period end, checked at the gate and again under the
//! fence); only the drain arm yields to force, and yielding there
//! means paying the fold synchronously rather than skipping it. Force means
//! "pay the remaining fold synchronously"; that is coherent only when the fold
//! has all its inputs, and on a lagging slot a forced close does not close
//! early, it corrupts the variance account. A currency failure returns the
//! standard gate-fail report (`closing`, `gate.passed = false`) with a `feed`
//! arm naming the cause, forced or not; the caller lets the feed catch up and
//! re-invokes, exactly like the drain gate. (0020's header calls this leg the
//! only non-bypassable arm — true when written, before the halt arm existed;
//! that migration is applied and immutable, so design-v3.2 §7.1 is the
//! authority.)
//!
//! `active` is not consulted: the feed consumes over the SQL peek/advance
//! interface, which holds the slot only during each tick, so a healthy feed
//! reads `active = false` between ticks. Currency subsumes liveness.
//!
//! `ledger_settle_pool(pool_id)` is the on-demand SAP shape (recalc-e §7):
//! force-drain ONE pool to its stream head synchronously — the same
//! generation-delta engine as the workers and the close, no sweep (residue is
//! close-time). The three worker-model shapes coexist: continuous workers
//! (`ledger_recalc_step` loops), on-demand (`ledger_settle_pool`), periodic
//! (`ledger_close_period`).

use pgrx::prelude::*;
use serde_json::{json, Value};

use crate::drain::{
    is_transient, post_entries_through, report_of, subtx_begin, subtx_release, subtx_rollback,
};
use crate::ledger_error_map;
use crate::recalc::{
    circle_json, claim_pool, drain_pool_to_head, escalated_pools, lock_all_items, lock_item,
    recalculated, resolve_accounts, DrainOutcome, DrainStats, REOPEN_REMEDY,
};
use crate::submit::{bail, require_read_committed};

/// The one advisory key that every close and every reopen holds exclusively. A
/// key per period is not enough: the close of a later period reads that this one
/// is closed, and a reopen must not commit between that read and the stamp.
const CLOSE_MUTEX: (i32, i32) = (32021, 0);

/// Advisory keyspace of the stamp fence of 0017. Period ids must fit int4.
const FENCE_CLASS: i32 = 32022;

/// The global stamp-fence slot (acct-1vur.3): every physical `trx_line`
/// insert takes its shared side, so uncovered-date backdates interlock with a
/// close that no per-period key would ever meet. No accounting_period may use
/// id 0.
const FENCE_SENTINEL: i32 = 0;

/// The fence blocks new activity into the period, so each re-check round can
/// only surface pools that committed before the fence — the loop converges in
/// practice in one round. Each open transfer receipt can add a round. This is the
/// fail-loud backstop.
const MAX_RECHECK_ROUNDS: usize = 64;

pub(crate) struct Period {
    end: String,
    pub(crate) state: String,
    pub(crate) closed_at: Option<String>,
    pub(crate) closed_by: Option<String>,
}

/// One gate-scoped pool: fifo, lifo or wac with physical activity ≤ end-of-period.
struct GatePool {
    pool_id: i64,
    unsettled_events: i64,
    unsettled_gross: i64,
    floor_pending: bool,
    /// The last pass stopped at a circle of transfers.
    circle: bool,
    /// The pool waits for a pass.
    queued: bool,
}

impl GatePool {
    fn lagging(&self) -> bool {
        self.unsettled_events > 0 || self.floor_pending || self.circle
    }
}

/// A pool of any method whose quantity is negative at the period end.
struct NegativePool {
    pool_id: i64,
    qty: i64,
}

struct SweepResult {
    pool_id: i64,
    residue: i64,
    posting_line_id: Option<i64>,
    drain: DrainStats,
}

/// Orchestrated close of one accounting period (recalc-e §2/§8). Returns the
/// close report; never silently forces or silently skips.
#[pg_extern]
fn ledger_close_period(period_id: i64, actor: &str, force: bool) -> pgrx::JsonB {
    require_read_committed("ledger_close_period");
    let key = advisory_key(period_id);
    lock_closes();

    let period = load_period(period_id);
    if period.state == "closed" {
        return pgrx::JsonB(json!({
            "period_id": period_id,
            "closed": true,
            "already_closed": true,
            "closed_at": period.closed_at,
            "closed_by": period.closed_by,
        }));
    }
    reject_out_of_order(period_id);
    if period.state == "open" {
        // The guard of 0046 waits for the entries that are being saved. Other
        // sessions see the new state only after this call commits, so the close
        // cannot go on in the same call.
        set_state(period_id, "open", "closing");
        return not_closed(period_id, "closing", "pending", json!({}));
    }

    let posted = post_entries_through(&period.end);
    let not_posted = entries_not_posted(&period.end);
    if not_posted["count"] != json!(0) {
        set_state(period_id, "closing", "open");
        let details = json!({"posted": posted, "not_posted": not_posted});
        return not_closed(period_id, "open", "queue", details);
    }
    if posted > 0 {
        return not_closed(period_id, "closing", "queue", json!({"posted": posted}));
    }

    // ORDER IS LOAD-BEARING: the event baseline is read BEFORE the WAL
    // position, never after. Every event visible to this count committed
    // before `gate_lsn` is read, so `confirmed_flush_lsn >= gate_lsn` proves
    // the whole counted set was delivered and applied. Reading the LSN first
    // would leave a window — an event committing between the two reads sits
    // ABOVE the LSN the currency leg proves (so it may be undelivered) yet is
    // already INSIDE the fence baseline (so the recount cannot see it) —
    // which reopens the exact stamp-wrong-then-wedge path this gate closes.
    // Events that commit after the count but before the LSN are simply absent
    // from the baseline and trip the fence recount: a retryable abort, never
    // a silent admit.
    let events_at_gate = in_period_event_count(&period.end);
    let gate_lsn = current_wal_lsn();

    let gate = gate_pools(&period.end);
    let lagging: Vec<Value> = gate.iter().filter(|g| g.lagging()).map(gate_json).collect();
    let g2b_total: i64 =
        gate.iter().filter(|g| g.lagging()).map(|g| g.unsettled_gross).sum();
    let feed_lag = feed_lag_bytes();

    // The feed-currency leg (0020). Force does not bypass it: an undelivered
    // straggler is a missing INPUT to the fold force promises to pay, so
    // forcing past it mis-values the period and misbooks the straggler's value
    // as sweep residue. A failure leaves the period `closing`, as a drain gate
    // failure does — the caller lets the feed catch up and re-invokes.
    // Pools halted by an unresolved escalation (acct-1vur.2b) cannot be
    // drained, so a close that would sweep one must fail loud and NAME it —
    // otherwise the operator sees only an un-drainable pool and no reason.
    // Force does not bypass this: the fold force promises to pay is exactly
    // the one that is blocked.
    let halted: Vec<Value> = escalated_pools()
        .into_iter()
        .filter(|(pool_id, _)| gate.iter().any(|g| g.pool_id == *pool_id))
        .map(|(pool_id, period_id)| {
            json!({
                "pool_id": pool_id,
                "closed_period_id": period_id,
                "reason": "recalc halted: re-fold contradicts a closed period",
                "remedy": REOPEN_REMEDY,
            })
        })
        .collect();

    let feed_state = feed_currency(&gate_lsn);

    // A period cannot close while a pool of any method is negative at the
    // period end. A short issue carries a temporary cost until a receipt fills
    // it, and freezing the period would freeze that cost.
    let negative = negative_pools(&period.end);

    // Only the drain arm yields to force, which pays the remaining fold below.
    let blocked = !halted.is_empty() || feed_state.is_some() || !negative.is_empty();
    if blocked || (!lagging.is_empty() && !force) {
        // More work of the feed or of the engine cannot correct these. A circle
        // can be gone after the next pass or the next delivery.
        let stopped = gate.iter().any(|g| g.circle && !g.queued);
        let needs_a_person = !halted.is_empty()
            || !negative.is_empty()
            || (feed_state.is_none() && stopped);
        if needs_a_person {
            set_state(period_id, "closing", "open");
        }
        let state = if needs_a_person { "open" } else { "closing" };
        return not_closed(period_id, state, "gate", json!({
            // Nothing was forced, because the close did not happen.
            // `force_requested` records what the caller asked for.
            "forced": false,
            "force_requested": force,
            "feed_lag_bytes": feed_lag,
            "gate": {
                "passed": false,
                "pools_in_scope": gate.len(),
                "lagging": lagging,
                "unsettled_gross_total": g2b_total,
                "feed": {"current": feed_state.is_none(), "reason": feed_state},
                "halted": halted,
                "negative": negative.iter().map(negative_json).collect::<Vec<_>>(),
                "circles": stopped_pools(),
            },
        }));
    }

    // An error of the last steps undoes them, and the period goes back to `open`.
    let sub = subtx_begin();
    let finished = PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
        Ok(drain_and_stamp(period_id, key, &period, actor, events_at_gate))
    }))
    .catch_others(Err)
    .execute();
    let (closed_at, swept, recheck_rounds) = match finished {
        Ok(result) => {
            subtx_release(sub);
            result
        }
        Err(cause) => {
            subtx_rollback(sub);
            let report = report_of(&cause);
            if is_transient(report.sql_error_code()) {
                cause.rethrow();
            }
            let error = report.message().to_string();
            set_state(period_id, "closing", "open");
            return not_closed(period_id, "open", "close", json!({"error": error}));
        }
    };

    let residues: Vec<Value> = swept
        .iter()
        .filter(|s| s.residue != 0)
        .map(|s| {
            json!({
                "pool_id": s.pool_id,
                "residue": s.residue,
                "posting_line_id": s.posting_line_id,
            })
        })
        .collect();
    let residue_abs_total: i64 = swept.iter().map(|s| s.residue.abs()).sum();
    pgrx::JsonB(json!({
        "period_id": period_id,
        "closed": true,
        "state": "closed",
        "forced": !lagging.is_empty(),
        "closed_at": closed_at,
        "closed_by": actor,
        "feed_lag_bytes": feed_lag,
        "gate": {
            "passed": lagging.is_empty(),
            "pools_in_scope": gate.len(),
            "lagging": lagging,
            "unsettled_gross_total": g2b_total,
            "feed": {"current": true, "reason": Value::Null},
            "halted": [],
            "negative": [],
        },
        "drained": {
            "pools": swept.len(),
            "passes": swept.iter().map(|s| s.drain.passes).sum::<i64>(),
            "settlements_written": swept.iter().map(|s| s.drain.settlements).sum::<i64>(),
            "adjustments_posted": swept.iter().map(|s| s.drain.adjustments).sum::<i64>(),
        },
        "sweep": {
            "pools_swept": swept.len(),
            "residues": residues,
            "residue_abs_total": residue_abs_total,
        },
        "recheck_rounds": recheck_rounds,
    }))
}

/// The part of a close that changes the ledger: pay the fold, take the fence, look
/// again, and stamp. Returns the close time, the swept pools and the number of
/// re-check rounds.
fn drain_and_stamp(
    period_id: i64,
    key: i32,
    period: &Period,
    actor: &str,
    events_at_gate: i64,
) -> (String, Vec<SweepResult>, usize) {
    // Drain + sweep every gate-scoped pool; then fence, re-check, and absorb
    // any straggler pools until a fresh-snapshot gate is clean.
    let mut adjustment_trx: Option<i64> = None;
    let mut swept: Vec<SweepResult> = Vec::new();
    // Pools that transfer to each other need more than one round, because a new
    // shipment cost queues the receiving pool again. Most of that work runs here,
    // before the fence stops all other submissions.
    lock_all_items();
    let max_rounds = MAX_RECHECK_ROUNDS + open_transfer_receipts(&period.end);
    sweep_until_clean(period_id, &period.end, max_rounds, &mut swept, &mut adjustment_trx);

    // The stamp fence, in two parts. The SENTINEL (32022, 0) is taken FIRST:
    // 0022's admission guard takes its shared side on every physical insert,
    // so this is what interlocks the close against a backdate into a date NO
    // period covers — the per-period key below cannot, since such an insert
    // never touches it. Sentinel-before-period is a total lock order shared
    // with the guard; reversing it here would deadlock against an inserter
    // holding shared on this period.
    advisory_lock(FENCE_CLASS, FENCE_SENTINEL);
    advisory_lock(FENCE_CLASS, key);
    let recheck_rounds =
        sweep_until_clean(period_id, &period.end, max_rounds, &mut swept, &mut adjustment_trx);

    // Still under the fence: no in-period physical event may have appeared
    // since the gate. The fence has waited out in-flight inserts and blocks
    // new ones, so this reading is final. A change means a backdate landed
    // during our drain/sweep — undelivered by construction, since the currency
    // leg passed at gate entry — which is the straggler class this gate
    // exists to stop. Fail loud and roll the whole close back rather than
    // stamp over it; the caller retries once the feed has delivered it.
    let events_at_fence = in_period_event_count(&period.end);
    if events_at_fence != events_at_gate {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "ledger_close_period: {} physical event(s) landed in period {period_id} \
                 during the close (gate saw {events_at_gate}, fence sees {events_at_fence}); \
                 they are not yet delivered by the feed — retry once the slot is current",
                events_at_fence - events_at_gate
            ),
        );
    }

    // The event count above covers recalculated pools only. A std or specific
    // issue that committed during the sweep can still leave its pool negative at
    // the period end. Under the fence this read is final.
    if let Some(n) = negative_pools(&period.end).first() {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "NegativeInventory: pool {} has quantity {} at the end of period {period_id}; \
                 post the missing receipt or correct the issue, then close again",
                n.pool_id, n.qty
            ),
        );
    }

    (stamp_closed(period_id, actor), swept, recheck_rounds)
}

/// The report of a call that did not close the period.
fn not_closed(period_id: i64, state: &str, step: &str, details: Value) -> pgrx::JsonB {
    let mut report =
        json!({"period_id": period_id, "closed": false, "state": state, "step": step});
    for (key, value) in details.as_object().expect("the details are an object") {
        report[key] = value.clone();
    }
    pgrx::JsonB(report)
}

/// The entries of `ledger_inbox` with a date up to the period end that the ledger
/// did not post: the number, and the first 100.
fn entries_not_posted(period_end: &str) -> Value {
    Spi::connect_mut(|client| -> Result<Option<pgrx::JsonB>, pgrx::spi::Error> {
        client
            .update(
                "SELECT jsonb_build_object( \
                            'count', count(*), \
                            'entries', COALESCE(jsonb_agg(jsonb_build_object( \
                                'id', id, 'trx_type', trx_type, 'source_id', source_id, \
                                'posted_at', posted_at, 'status', status, 'error', error) \
                                ORDER BY id) FILTER (WHERE n <= 100), '[]')) \
                   FROM (SELECT *, row_number() OVER (ORDER BY id) AS n FROM ledger_inbox \
                          WHERE status IN ('pending', 'failed') \
                            AND posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC')) e",
                None,
                &[period_end.to_string().into()],
            )?
            .first()
            .get::<pgrx::JsonB>(1)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: read of ledger_inbox failed: {e}"),
        )
    })
    .expect("an aggregate returns a row")
    .0
}

/// Sweep every gate-scoped pool that is not swept yet, or that is dirty again,
/// until a fresh gate is clean. Ascending pool order, as the feed. Returns the
/// number of rounds.
///
/// Each round fixes at least the next shipment in date order, because transfers
/// cannot form a circle here. So the rounds end.
fn sweep_until_clean(
    period_id: i64,
    period_end: &str,
    max_rounds: usize,
    swept: &mut Vec<SweepResult>,
    adjustment_trx: &mut Option<i64>,
) -> usize {
    let mut rounds = 0;
    loop {
        let dirty: Vec<i64> = gate_pools(period_end)
            .iter()
            .filter(|g| g.lagging() || !swept.iter().any(|s| s.pool_id == g.pool_id))
            .map(|g| g.pool_id)
            .collect();
        if dirty.is_empty() {
            return rounds;
        }
        rounds += 1;
        if rounds > max_rounds {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!(
                    "ledger_close_period: period {period_id} gate did not quiesce \
                     after {max_rounds} rounds"
                ),
            );
        }
        for pool_id in dirty {
            let result = sweep_pool(pool_id, period_end, adjustment_trx);
            match swept.iter_mut().find(|s| s.pool_id == pool_id) {
                Some(prior) => merge_sweep(prior, result),
                None => swept.push(result),
            }
        }
    }
}

/// Transfer receipts up to the period end that are not in a closed period.
fn open_transfer_receipts(period_end: &str) -> usize {
    Spi::connect_mut(|client| -> Result<i64, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT count(*) FROM trx_line \
              WHERE shipment_line_id IS NOT NULL \
                AND posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC') \
                AND posted_at >= COALESCE((SELECT max(end_date) + 1 FROM accounting_period \
                                            WHERE state = 'closed')::timestamp \
                                          AT TIME ZONE 'UTC', '-infinity')",
            None,
            &[period_end.to_string().into()],
        )?;
        Ok(t.next().and_then(|row| row.get::<i64>(1).ok().flatten()).unwrap_or(0))
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: transfer count failed: {e}"),
        )
    }) as usize
}

/// The pools that stopped at a circle of transfers, for the report of a gate that
/// did not pass.
fn stopped_pools() -> Vec<Value> {
    Spi::connect_mut(|client| -> Result<Vec<Value>, pgrx::spi::Error> {
        let t = client.update(
            "SELECT pool_id, circle_trx_line_id FROM transfer_circles ORDER BY pool_id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in t {
            out.push(json!({
                "pool_id": row.get::<i64>(1)?,
                "transfer_receipt_line": row.get::<i64>(2)?,
                "reason": "the cost of this pool depends on transfers that form a circle",
            }));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: transfer circle read failed: {e}"),
        )
    })
}

/// Force-drain one pool to its stream head synchronously (recalc-e §7, the
/// SAP on-demand shape). Pure drain — the residue sweep is close-time only.
#[pg_extern]
fn ledger_settle_pool(pool_id: i64) -> pgrx::JsonB {
    require_read_committed("ledger_settle_pool");
    lock_item(pool_id);
    match drain_pool_to_head(pool_id) {
        DrainOutcome::NonStrict { method } => pgrx::JsonB(json!({
            "pool_id": pool_id,
            "method": method,
            "skipped": "non_strict_method",
        })),
        DrainOutcome::Drained(s) => match &s.escalated {
            // Halting is not settling. The on-demand shape is the most likely
            // operator reaction to a stuck pool, so it must not answer "true".
            Some(e) => pgrx::JsonB(json!({
                "pool_id": pool_id,
                "settled": false,
                "halted": {
                    "closed_period_id": e.closed_period_id,
                    "depletion_trx_line_id": e.depletion_trx_line_id,
                    "diverging_depletions": e.diverging_depletions,
                    "reason": "recalc halted: re-fold contradicts frozen history",
                    "remedy": REOPEN_REMEDY,
                },
                "passes": s.passes,
            })),
            None if s.circle.is_some() => pgrx::JsonB(json!({
                "pool_id": pool_id,
                "settled": false,
                "circle": s.circle.as_ref().map(circle_json),
                "passes": s.passes,
            })),
            None => pgrx::JsonB(json!({
                "pool_id": pool_id,
                "settled": true,
                "passes": s.passes,
                "settlements_written": s.settlements,
                "adjustments_posted": s.adjustments,
                "generation": s.generation,
            })),
        },
    }
}

/// The G1 gauge: slot lag in bytes (NULL when no `ledger_feed` slot exists).
/// Informational in the close report — the gate's `pool_settlement` state is
/// only as current as the feed, so no caller should close blind to a lagging
/// slot.
fn feed_lag_bytes() -> Option<i64> {
    Spi::connect_mut(|client| -> Result<Option<i64>, pgrx::spi::Error> {
        let mut t = client.update("SELECT lag_bytes FROM feed_lag", None, &[])?;
        Ok(t.next().and_then(|row| row.get::<i64>(1).ok().flatten()))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: feed gauge failed: {e}"))
    })
}

/// The WAL position every already-committed event sits at or below.
///
/// This MUST be the same pointer the feed anchors to (`pg_current_wal_lsn()`,
/// consumer.rs `ingest_once`), not `pg_current_wal_insert_lsn()`. The insert
/// pointer runs ahead of the write pointer by any WAL still in buffers, and
/// the feed's empty-tick anchor can never reach it — demanding it makes the
/// currency leg permanently unsatisfiable (measured: a slot freshly caught up
/// still reads tens of bytes "behind").
///
/// Soundness rests on `synchronous_commit = on` (the configured default):
/// a commit record is flushed before the committing backend returns, so the
/// write pointer is at or past every committed event. Under
/// `synchronous_commit = off` the write pointer could trail a committed
/// event; that configuration would need the feed's anchor moved in step.
fn current_wal_lsn() -> String {
    Spi::connect_mut(|client| -> Result<Option<String>, pgrx::spi::Error> {
        let mut t = client.update("SELECT pg_current_wal_lsn()::text", None, &[])?;
        Ok(t.next().and_then(|row| row.get::<String>(1).ok().flatten()))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: wal lsn read failed: {e}"))
    })
    .unwrap_or_else(|| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "ledger_close_period: pg_current_wal_lsn() returned NULL".to_string(),
        )
    })
}

/// The feed-currency leg (0020). `None` means current — or waived by
/// `close_gate_config.feed_required = FALSE`; `Some(reason)` names the failure
/// for the gate report.
///
/// Checked, in order: the slot exists, it has not been invalidated (dropping
/// WAL it never delivered is exactly the silent-loss case
/// `max_slot_wal_keep_size` permits), and its `confirmed_flush_lsn` — the D8
/// delivered-and-applied cursor — has reached `gate_lsn`.
///
/// The slot is matched by name AND `database = current_database()` AND
/// `slot_type = 'logical'`: replication slot names are cluster-global, so a
/// same-named slot belonging to another database on this shared cluster would
/// otherwise satisfy the gate while this database's feed was dead.
///
/// One gap is ACCEPTED rather than closed here, by decision: a slot DROPPED
/// and re-created past an undelivered gap reads current, so this leg passes
/// and a close can complete over events that were never delivered. Gating on
/// a "reseed pending" flag was considered and declined. The posture instead is
/// that recovery SURFACES the damage and reopen REPAIRS it —
/// `ledger_feed_reseed()` re-folds every strict pool, a pool whose re-fold
/// contradicts a frozen period halts into `recalc_escalation` (named in this
/// gate's `halted` arm), and the exit is `ledger_reopen_period`.
/// The period-coverage side door is closed separately by acct-1vur.3.
fn feed_currency(gate_lsn: &str) -> Option<String> {
    Spi::connect_mut(|client| -> Result<Option<String>, pgrx::spi::Error> {
        let required = client
            .update("SELECT feed_required FROM close_gate_config", None, &[])?
            .next()
            .and_then(|row| row.get::<bool>(1).ok().flatten())
            .unwrap_or(true);
        if !required {
            return Ok(None);
        }
        let mut t = client.update(
            "SELECT s.wal_status, s.invalidation_reason, \
                    s.confirmed_flush_lsn IS NULL, \
                    COALESCE(s.confirmed_flush_lsn >= $1::pg_lsn, false), \
                    COALESCE(pg_wal_lsn_diff($1::pg_lsn, s.confirmed_flush_lsn), 0)::bigint \
               FROM pg_replication_slots s \
              WHERE s.slot_name = 'ledger_feed' \
                AND s.slot_type = 'logical' \
                AND s.database = current_database()",
            None,
            &[gate_lsn.to_string().into()],
        )?;
        let Some(row) = t.next() else {
            return Ok(Some("slot_absent".to_string()));
        };
        let wal_status = row.get::<String>(1)?.unwrap_or_default();
        let invalidation = row.get::<String>(2)?;
        let no_cursor = row.get::<bool>(3)?.unwrap_or(true);
        let current = row.get::<bool>(4)?.unwrap_or(false);
        let behind = row.get::<i64>(5)?.unwrap_or(0);
        if let Some(reason) = invalidation {
            return Ok(Some(format!("slot_invalidated: {reason}")));
        }
        if wal_status == "lost" {
            return Ok(Some("slot_invalidated: wal_status=lost".to_string()));
        }
        if no_cursor {
            // A slot that has never confirmed anything is not "0 bytes behind".
            return Ok(Some("slot_no_cursor".to_string()));
        }
        if !current {
            return Ok(Some(format!("slot_behind_by_{behind}_bytes")));
        }
        Ok(None)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: feed currency check failed: {e}"),
        )
    })
}

/// Count of physical (non-`cost_adjustment_line`) events inside the period on
/// gate-scoped (recalculated) pools. Compared across the fence to detect a
/// mid-close arrival. Only those pools carry settlement state a straggler can
/// wedge, so std/specific activity must not abort an otherwise-good close.
fn in_period_event_count(end_date: &str) -> i64 {
    Spi::connect_mut(|client| -> Result<i64, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT count(*)::bigint FROM trx_line t \
               JOIN pool p ON p.id = t.pool_id \
              WHERE recalc_owns(p.method) \
                AND t.line_type <> 'cost_adjustment_line' \
                AND t.posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC')",
            None,
            &[end_date.to_string().into()],
        )?;
        Ok(t.next().and_then(|row| row.get::<i64>(1).ok().flatten()).unwrap_or(0))
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: in-period event count failed: {e}"),
        )
    })
}

/// Every pool, of any method, whose physical lines up to the period end sum to
/// a negative quantity. Reads the lines and not the aggregate, because a
/// next-period receipt can hide a shortage that is open at the period end.
fn negative_pools(end_date: &str) -> Vec<NegativePool> {
    Spi::connect_mut(|client| -> Result<Vec<NegativePool>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT t.pool_id, sum(t.qty)::bigint FROM trx_line t \
              WHERE t.line_type <> 'cost_adjustment_line' \
                AND t.posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC') \
              GROUP BY t.pool_id HAVING sum(t.qty) < 0 \
              ORDER BY t.pool_id",
            None,
            &[end_date.to_string().into()],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push(NegativePool {
                pool_id: row.get::<i64>(1)?.expect("trx_line.pool_id NOT NULL"),
                qty: row.get::<i64>(2)?.expect("sum over a group is NOT NULL"),
            });
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: negative inventory query failed: {e}"),
        )
    })
}

fn negative_json(n: &NegativePool) -> Value {
    json!({"pool_id": n.pool_id, "qty": n.qty})
}

fn advisory_key(period_id: i64) -> i32 {
    i32::try_from(period_id).unwrap_or_else(|_| {
        bail(
            PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("ledger_close_period: period id {period_id} exceeds the advisory int4 keyspace"),
        )
    })
}

/// Wait until no other close or reopen runs, and keep them out.
pub(crate) fn lock_closes() {
    advisory_lock(CLOSE_MUTEX.0, CLOSE_MUTEX.1);
}

/// Take an exclusive xact-scope advisory lock. Runs as a mutable SPI
/// statement deliberately: pgrx executes read-only SPI on the call-start
/// snapshot until the transaction's first mutable statement, and everything
/// after this lock (period state, gate, re-check) must read fresh snapshots —
/// a concurrent closer's committed stamp, a straggler's committed event.
fn advisory_lock(class: i32, key: i32) {
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client
            .update("SELECT pg_advisory_xact_lock($1, $2)", None, &[class.into(), key.into()])?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("advisory lock failed: {e}"))
    })
}

pub(crate) fn load_period(period_id: i64) -> Period {
    Spi::connect_mut(|client| -> Result<Option<Period>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT end_date::text, state, closed_at::text, closed_by \
               FROM accounting_period WHERE id = $1",
            None,
            &[period_id.into()],
        )?;
        Ok(t.next().map(|row| Period {
            end: row.get::<String>(1).ok().flatten().expect("end_date NOT NULL"),
            state: row.get::<String>(2).ok().flatten().expect("state NOT NULL"),
            closed_at: row.get::<String>(3).ok().flatten(),
            closed_by: row.get::<String>(4).ok().flatten(),
        }))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("accounting_period {period_id}: load failed: {e}"))
    })
    .unwrap_or_else(|| {
        bail(
            PgSqlErrorCode::ERRCODE_UNDEFINED_OBJECT,
            format!("accounting_period {period_id} does not exist"),
        )
    })
}

/// Periods close in start_date order (see the module doc); an earlier
/// still-open period fails loud.
fn reject_out_of_order(period_id: i64) {
    let prior = Spi::connect_mut(|client| -> Result<Option<i64>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT p.id FROM accounting_period p \
              WHERE p.state <> 'closed' \
                AND p.start_date < (SELECT start_date FROM accounting_period WHERE id = $1) \
              ORDER BY p.start_date LIMIT 1",
            None,
            &[period_id.into()],
        )?;
        Ok(t.next().and_then(|row| row.get::<i64>(1).ok().flatten()))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: order check failed: {e}"))
    });
    if let Some(prior) = prior {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "ledger_close_period: accounting_period {prior} is still open; \
                 periods close in start_date order"
            ),
        );
    }
}

/// The gate scope: recalculated pools with any physical activity at or before
/// end-of-period, with their unsettled-tail lag (G2a) and gross value (G2b)
/// clipped to ≤ end-of-period, and whether a recost floor sits at/below the
/// period end. Pre-period activity counts: the period's valuation folds over
/// everything at or before its end.
fn gate_pools(end_date: &str) -> Vec<GatePool> {
    Spi::connect_mut(|client| -> Result<Vec<GatePool>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT p.id, lag.cnt, lag.gross, \
                    (ps.recost_floor_posted_at IS NOT NULL \
                     AND ps.recost_floor_posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC')), \
                    ps.circle_trx_line_id IS NOT NULL, \
                    EXISTS (SELECT 1 FROM recalc_queue q WHERE q.pool_id = p.id) \
               FROM pool p \
               LEFT JOIN pool_settlement ps ON ps.pool_id = p.id \
               LEFT JOIN LATERAL ( \
                   SELECT count(*)::bigint AS cnt, \
                          COALESCE(sum(COALESCE(abs(t.value_amount), abs(t.qty) * t.unit_cost)), 0)::bigint AS gross \
                     FROM trx_line t \
                    WHERE t.pool_id = p.id \
                      AND t.line_type <> 'cost_adjustment_line' \
                      AND t.posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC') \
                      AND (ps.settled_through_posted_at IS NULL \
                           OR (t.posted_at, t.id) \
                              > (ps.settled_through_posted_at, ps.settled_through_id)) \
               ) lag ON true \
              WHERE recalc_owns(p.method) \
                AND EXISTS (SELECT 1 FROM trx_line t2 \
                             WHERE t2.pool_id = p.id \
                               AND t2.line_type <> 'cost_adjustment_line' \
                               AND t2.posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC')) \
              ORDER BY p.id",
            None,
            &[end_date.to_string().into()],
        )?;
        let mut out = Vec::new();
        while let Some(row) = t.next() {
            out.push(GatePool {
                pool_id: row.get::<i64>(1)?.expect("pool.id NOT NULL"),
                unsettled_events: row.get::<i64>(2)?.unwrap_or(0),
                unsettled_gross: row.get::<i64>(3)?.unwrap_or(0),
                floor_pending: row.get::<bool>(4)?.unwrap_or(false),
                circle: row.get::<bool>(5)?.unwrap_or(false),
                queued: row.get::<bool>(6)?.unwrap_or(false),
            });
        }
        Ok(out)
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: gate query failed: {e}"))
    })
}

fn gate_json(g: &GatePool) -> Value {
    json!({
        "pool_id": g.pool_id,
        "unsettled_events": g.unsettled_events,
        "unsettled_gross_value": g.unsettled_gross,
        "recost_floor_pending": g.floor_pending,
    })
}

fn set_state(period_id: i64, from: &str, to: &str) {
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        client.update(
            "UPDATE accounting_period SET state = $3 WHERE id = $1 AND state = $2",
            None,
            &[period_id.into(), from.to_string().into(), to.to_string().into()],
        )?;
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: change of period {period_id} to {to} failed: {e}"),
        )
    })
}

fn stamp_closed(period_id: i64, actor: &str) -> String {
    Spi::connect_mut(|client| -> Result<Option<String>, pgrx::spi::Error> {
        let mut t = client.update(
            "UPDATE accounting_period \
                SET state = 'closed', closed_at = now(), closed_by = $2 \
              WHERE id = $1 AND state = 'closing' \
              RETURNING closed_at::text",
            None,
            &[period_id.into(), actor.to_string().into()],
        )?;
        Ok(t.next().and_then(|row| row.get::<String>(1).ok().flatten()))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: stamp failed: {e}"))
    })
    .unwrap_or_else(|| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: period {period_id} state changed underneath the closer mutex"),
        )
    })
}

/// Drain one pool to head and true its aggregate to the authoritative
/// value, posting the residue to the variance account. Lock order matches the
/// engine workers (queue row, then aggregate row): the queue-row claim is the
/// per-pool fold exclusivity, and the aggregate lock freezes hot-path commits
/// on this pool (every FL statement's first write is the aggregate upsert)
/// until this transaction resolves — which is what makes `value_sum := Σ
/// layer value` exact rather than racing a concurrent append's contribution.
fn sweep_pool(
    pool_id: i64,
    period_end: &str,
    adjustment_trx: &mut Option<i64>,
) -> SweepResult {
    let claim = claim_pool(pool_id);
    if !recalculated(&claim.method) {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: sweep reached pool {pool_id}, which the engine does not cost"),
        );
    }
    let has_aggregate = lock_aggregate(pool_id);
    let drain = match drain_pool_to_head(pool_id) {
        DrainOutcome::Drained(s) => s,
        DrainOutcome::NonStrict { .. } => unreachable!("method checked above"),
    };
    // A divergence discovered by the close's OWN drain: the gate-time halted
    // check could not have seen it. Abort by name rather than sweeping a pool
    // whose fold is contradicted (which would absorb the divergence into
    // variance) or spinning the re-check loop to its cap and dying anonymous.
    // The close is one transaction, so the escalation row rolls back with it —
    // the error carries the same facts, and a worker tick records it durably.
    if let Some(e) = &drain.escalated {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "RecalcHalted: close aborted — pool {pool_id} re-folds against frozen \
                 history ({}), diverging depletions {}, exemplar trx_line {}. Costing on \
                 this pool cannot proceed; {REOPEN_REMEDY}. Run ledger_recalc_step() to record it in \
                 recalc_escalations.",
                match e.closed_period_id {
                    Some(p) => format!("closed period {p}"),
                    None => "below the closed-period frontier".to_string(),
                },
                e.diverging_depletions,
                e.depletion_trx_line_id,
            ),
        );
    }
    if let Some(c) = &drain.circle {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "TransferCircle: the cost of pool {pool_id} depends on transfers that form a \
                 circle between the pools {:?} (transfer receipt lines {:?}). Give the item a \
                 shorter range or the moving average for the open accounting period, or enter the \
                 receipt that is missing from a short pool, and then close again",
                c.pool_ids, c.receipt_line_ids
            ),
        );
    }
    if !has_aggregate {
        // No aggregate row means no hot-path activity ever reached the pool;
        // nothing to true up.
        return SweepResult { pool_id, residue: 0, posting_line_id: None, drain };
    }
    if claim.method == "wac" {
        require_exact_average(pool_id);
        reject_unapplied_adjustment(pool_id, period_end);
        return SweepResult { pool_id, residue: 0, posting_line_id: None, drain };
    }
    let residue = apply_residue(pool_id);
    let posting_line_id = (residue != 0)
        .then(|| post_residue_gl(pool_id, residue, period_end, adjustment_trx));
    SweepResult { pool_id, residue, posting_line_id, drain }
}

fn merge_sweep(prior: &mut SweepResult, next: SweepResult) {
    prior.residue += next.residue;
    if next.posting_line_id.is_some() {
        prior.posting_line_id = next.posting_line_id;
    }
    prior.drain.passes += next.drain.passes;
    prior.drain.settlements += next.drain.settlements;
    prior.drain.adjustments += next.drain.adjustments;
    prior.drain.generation = next.drain.generation;
}

/// Lock the pool's aggregate row for the rest of this transaction. Returns
/// whether the row exists.
fn lock_aggregate(pool_id: i64) -> bool {
    Spi::connect_mut(|client| -> Result<bool, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT 1 FROM pool_state WHERE pool_id = $1 AND layer_id = 0 FOR UPDATE",
            None,
            &[pool_id.into()],
        )?;
        Ok(t.next().is_some())
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: aggregate lock failed: {e}"))
    })
}

/// An average cost pool has no residue: every posting changes `value_sum` by its
/// exact amount, so at the head of the stream the aggregate equals the engine's
/// own stock, less an open shortage, plus an unapplied adjustment. A difference is a defect, and a close must
/// not freeze it.
fn require_exact_average(pool_id: i64) {
    let (qty, value) = Spi::connect_mut(|client| -> Result<(i64, i64), pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT agg.qty - (ps.settled_qty - ps.short_qty), \
                    agg.value_sum - (ps.settled_value - ps.short_value + ps.unapplied_value) \
               FROM pool_state agg JOIN pool_settlement ps ON ps.pool_id = agg.pool_id \
              WHERE agg.pool_id = $1 AND agg.layer_id = 0",
            None,
            &[pool_id.into()],
        )?;
        let row = t.next().expect("a drained pool has an aggregate and a settlement row");
        Ok((row.get(1)?.expect("NOT NULL"), row.get(2)?.expect("NOT NULL")))
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: average cost read failed: {e}"),
        )
    });
    if (qty, value) != (0, 0) {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!(
                "AverageMismatch: pool {pool_id} differs from its recalculated stock by \
                 quantity {qty} and value {value}"
            ),
        );
    }
}

/// A period cannot close while a manual adjustment in it has no stock that can
/// carry its value. Force does not bypass this. The operator posts the missing
/// receipt, or reverses the adjustment in the same range.
fn reject_unapplied_adjustment(pool_id: i64, period_end: &str) {
    let found = Spi::connect_mut(|client| -> Result<Option<(i64, i64)>, pgrx::spi::Error> {
        let mut t = client.update(
            "SELECT l.id, ps.unapplied_value \
               FROM pool_settlement ps JOIN trx_line l ON l.id = ps.unapplied_trx_line_id \
              WHERE ps.pool_id = $1 \
                AND l.posted_at < (($2::date + 1)::timestamp AT TIME ZONE 'UTC')",
            None,
            &[pool_id.into(), period_end.to_string().into()],
        )?;
        Ok(match t.next() {
            Some(row) => Some((row.get(1)?.expect("NOT NULL"), row.get(2)?.expect("NOT NULL"))),
            None => None,
        })
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_close_period: unapplied adjustment read failed: {e}"),
        )
    });
    if let Some((line, value)) = found {
        bail(
            PgSqlErrorCode::ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE,
            format!(
                "UnappliedAdjustment: pool {pool_id} has the manual cost adjustment {line}, and \
                 its range has no quantity or not enough value to carry it (open value {value})"
            ),
        );
    }
}

/// True the aggregate to the authoritative value in one statement: Σ open-layer
/// value, less the temporary value of a shortage that a next-period issue
/// opened (`pool_settlement.short_value`);
/// `RETURNING old` yields the residue being absorbed (0 when already exact —
/// the guarded WHERE skips the write entirely). Runs after the drain, under
/// the aggregate row lock taken before it.
fn apply_residue(pool_id: i64) -> i64 {
    Spi::connect_mut(|client| -> Result<i64, pgrx::spi::Error> {
        let mut t = client.update(
            "UPDATE pool_state agg \
                SET value_sum = lay.v, \
                    unit_cost = CASE WHEN agg.qty > 0 \
                                     THEN banker_div(lay.v::numeric, agg.qty) \
                                     ELSE agg.unit_cost END \
               FROM (SELECT (COALESCE((SELECT sum(value_sum) FROM pool_state \
                                        WHERE pool_id = $1 AND layer_id > 0), 0) \
                             - COALESCE((SELECT short_value FROM pool_settlement \
                                          WHERE pool_id = $1), 0))::bigint AS v) lay \
              WHERE agg.pool_id = $1 AND agg.layer_id = 0 \
                AND agg.value_sum IS DISTINCT FROM lay.v \
              RETURNING old.value_sum - lay.v",
            None,
            &[pool_id.into()],
        )?;
        Ok(t.next().and_then(|row| row.get::<i64>(1).ok().flatten()).unwrap_or(0))
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: residue update failed: {e}"))
    })
}

/// Post one residue as a zero-qty `cost_adjustment_line` + `posting_line`.
/// A positive residue means the aggregate book value overstated the
/// authoritative layer value — value leaves inventory into variance; a
/// negative residue reverses. All of a close's residues ride ONE
/// `cost_adjustment` trx. The journal row carries the last instant of the
/// closed period; the trx and its lines carry the time of the run, as the
/// engine's corrections do.
fn post_residue_gl(
    pool_id: i64,
    residue: i64,
    period_end: &str,
    adjustment_trx: &mut Option<i64>,
) -> i64 {
    let accounts = resolve_accounts(pool_id);
    let Some(variance) = accounts.variance else {
        ledger_error_map::raise_ledger_error(ledger_core::LedgerError::MissingVarianceAccount {
            pool_id,
        });
        unreachable!()
    };
    let inventory = accounts.receipt.0;
    let (debit, credit) = if residue > 0 { (variance, inventory) } else { (inventory, variance) };
    let amount = residue.checked_abs().unwrap_or_else(|| {
        bail(
            PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            format!("ledger_close_period: residue overflows bigint (pool {pool_id})"),
        )
    });

    Spi::connect_mut(|client| -> Result<i64, pgrx::spi::Error> {
        let trx_id = match *adjustment_trx {
            Some(id) => id,
            None => {
                let id = client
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
                *adjustment_trx = Some(id);
                id
            }
        };
        let posting_line_id = client
            .update(
                "WITH tl AS ( \
                    INSERT INTO trx_line \
                           (trx_id, pool_id, line_type, source_id, qty, unit_cost, \
                            source_trx_line_id, posted_at) \
                    VALUES ($1, $2, 'cost_adjustment_line', NULL, 0, 0, NULL, now()) \
                    RETURNING id \
                 ) \
                 INSERT INTO posting_line \
                        (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
                 SELECT tl.id, 'cost_adjustment', $3, $4, $5, \
                        (($6::date + 1)::timestamp AT TIME ZONE 'UTC') - interval '1 microsecond' \
                   FROM tl \
                 RETURNING id",
                None,
                &[
                    trx_id.into(),
                    pool_id.into(),
                    amount.into(),
                    debit.into(),
                    credit.into(),
                    period_end.into(),
                ],
            )?
            .first()
            .get::<i64>(1)?
            .expect("posting_line insert returns id");
        Ok(posting_line_id)
    })
    .unwrap_or_else(|e| {
        bail(PgSqlErrorCode::ERRCODE_INTERNAL_ERROR, format!("ledger_close_period: residue GL post failed: {e}"))
    })
}
