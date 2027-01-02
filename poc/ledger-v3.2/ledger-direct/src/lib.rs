//! ledger-direct: pgrx extension for the ledger-v3.2 hot path.
//!
//! Authoritative spec: `poc/design_research/design-v3.2.md` §3 (hot-path
//! semantics) / §4 (SPI surface).
//!
//! Two SPI entry points:
//!
//! - `ledger_submit_trx(trx_type, source_id, posted_at, lines)` — the direct
//!   path. Callers send inventory facts only (`pool_id, line_type, qty`, and
//!   the total `value` of a receipt); the ledger resolves GL accounts from `posting_account_map`
//!   (§3.7). Dispatch is per pool method:
//!     - WAC — SPIKE-B single-statement commutative CTEs (a depletion takes its
//!       share of the pool value, and a temporary cost for a shortage, cost
//!       leg posted). No `pool_lock`, no Rust round-trip.
//!     - FIFO / LIFO — the same shape: a receipt posts its value, and a depletion
//!       posts at the temporary cost of the pool's basis. The recalc engine alone
//!       knows the layers, and it posts the difference to the final cost.
//!     - STD / specific — the ledger-core dispatch (stateful / multi-leg):
//!       pool-row locks, hydrate, `plan_apply`, bulk write.
//!
//! - `ledger_staging_drain(limit)` — the SPIKE-A staging-table committer:
//!   claims pending `ledger_inbox` rows FOR UPDATE SKIP LOCKED in id order and
//!   applies each through the same dispatch inside a per-submission
//!   subtransaction (failures mark the row 'failed' and roll back only that
//!   submission). An entry for a specific unit that is not ready waits.
//!
//! - `ledger_recalc_step()` — one recalc-engine worker tick (design-v3.2 §5):
//!   claims ONE dirty pool from `recalc_queue` FOR UPDATE SKIP LOCKED, replays
//!   its physical stream in R-1 `(posted_at, id)` order through the
//!   ledger-core FIFO, LIFO or average cost fold (incremental from the persisted
//!   checkpoint; full-opening on a recost floor), and writes the
//!   generation-keyed settlement + GL cost adjustments in the same
//!   transaction. N looping connections = N workers (continuous cadence).
//!
//! - `ledger_close_period(period_id, actor, force)` — the orchestrated period
//!   close (design-v3.2 §7 / recalc-e), one step per call: pending close, post the
//!   queued entries of the period, and then the recalc-drain gate on the period-scoped
//!   G2a, synchronous drain (forced close drains, never skips), the
//!   variance-into-empty-pool residue sweep that makes each pool's aggregate
//!   `value_sum` exactly equal its authoritative open-layer value, and the
//!   immutable finalize stamp (`state → closed`; the 0017 triggers make the
//!   period lock a schema invariant; PeriodClosed = SQLSTATE 55000).
//!
//! - `ledger_reopen_period(period_id, actor, reason)` — open the latest closed
//!   period again, and restart the pools that halted against it (§7.5).
//!
//! - `ledger_settle_pool(pool_id)` — force-drain ONE pool to its stream head
//!   synchronously (the on-demand worker shape; recalc-e §7).
//!
//! - `ledger_change_standard_cost(sku_id, location_id, unit_cost, start_at)` —
//!   a standard cost that is valid from a date in an open period. It revalues
//!   the stock at that date and corrects the later entries (§5.1e).
//!
//! The extension allocates no shared memory: every submission's work happens in
//! the calling backend, so `_PG_init` is a no-op beyond pgrx wiring.
//!
//! Module map:
//! - `submit`           — `ledger_submit_trx` + the shared `apply_submission`
//! - `cte`              — the four commutative single-statement CTEs
//! - `hydration`        — pool-row locks and the locked state (STD / specific)
//! - `bulk_write`       — writes of a ledger-core plan (STD / specific)
//! - `kept_plan`        — prepared statements that last as long as the backend
//! - `accounts`         — the reader of `posting_account_map`
//! - `drain`            — `ledger_staging_drain`
//! - `recalc`           — `ledger_recalc_step` + the claimed-pass machinery
//! - `close`            — `ledger_close_period` / `ledger_settle_pool`
//! - `reopen`           — `ledger_reopen_period`
//! - `revalue`          — `ledger_change_standard_cost`
//! - `ledger_error_map` — LedgerError → ereport!(ERROR, ...) at the SPI boundary

#![allow(unexpected_cfgs)]

use pgrx::prelude::*;

::pgrx::pg_module_magic!();

pub(crate) mod accounts;
pub(crate) mod bulk_write;
pub(crate) mod close;
pub(crate) mod cte;
pub(crate) mod drain;
pub(crate) mod hydration;
pub(crate) mod kept_plan;
pub(crate) mod ledger_error_map;
pub(crate) mod recalc;
pub(crate) mod reopen;
pub(crate) mod revalue;
pub(crate) mod submit;

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {}

/// One-line smoke banner: confirms the extension loads and the SPI surface is
/// wired.
#[pg_extern]
fn ledger_direct_hello() -> String {
    format!(
        "ledger_direct {} — v3.2 hot path: ledger_submit_trx (per-method dispatch) + ledger_staging_drain",
        env!("CARGO_PKG_VERSION"),
    )
}
