//! ledger-core: pure-Rust cost-ledger transformation core for ledger-v3.2.
//!
//! Authoritative spec: `poc/design_research/design-v3.2.md` (§3 fixes the hot-path
//! shapes, §5 the recalc engine).
//!
//! No pgrx, no DB — unit-testable in isolation.
//!
//! - [`plan_apply`] plans the lines of STD and specific pools. SPI-side callers feed
//!   it a [`Snapshot`] of the touched pools and apply the returned [`PlanResult`].
//!   The hot path of the other methods is one SQL statement per line.
//! - [`strict_fold`] (FIFO and LIFO), [`average_fold`] (WAC) and
//!   [`find_transfer_circle`] are the recalc engine's part.
//!
//! Numeric model (design-v3.1 §3.0): BIGINT at 1e-6 fixed precision. Each division
//! rounds once, half to even, over an i128 numerator ([`banker_div`]).

mod error;
mod method;
mod numeric;
mod plan;
mod snapshot;
mod specific;
mod standard; // not `std`, which would shadow ::std
mod strict;
mod transfer;
mod wac;

pub use error::LedgerError;
pub use method::{plan_apply, PoolMethod};
pub use numeric::banker_div;
pub use plan::{
    LineType, PlanResult, PoolStateMutation, PostingEventType, PostingLineRequest, TrxLineOutput,
    TrxLineRequest,
};
pub use snapshot::{PoolStateRow, PostingAccounts, Snapshot, StandardCost};
pub use strict::{
    open_shortage, strict_fold, DepletionCosting, LayerDraw, StrictEvent, StrictFoldOutput,
    StrictLayer,
};
pub use transfer::{find_transfer_circle, TransferCircle, TransferEntry};
pub use wac::{average_fold, AverageEvent, AverageFold, AverageStock, Resume, Unapplied};
