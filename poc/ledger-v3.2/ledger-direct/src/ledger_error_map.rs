//! Map [`ledger_core::LedgerError`] to PG `ereport!(ERROR, ...)`.
//!
//! Raising ereport! at the SPI boundary aborts the caller's user-tx and the
//! SQLSTATE surfaces to the client.
//!
//! SQLSTATE assignment:
//!   SpecificUnitMissing    → INTEGRITY_CONSTRAINT_VIOLATION (23000) — a
//!     depletion of a specific pool that holds no unit (§3.4).
//!   MethodMismatch         → DATA_EXCEPTION (22000) — a pool of another method than
//!     STD and specific reached plan_apply (dispatch bug).
//!   UnknownPool            → UNDEFINED_OBJECT (42704) — line references a pool
//!     with no `pool` row.
//!   MissingStandardCost    → DATA_EXCEPTION (22000) — STD pool (or a
//!     'standard'-basis FIFO/LIFO depletion) with no standard_cost row (§3.3).
//!   MissingPostingAccounts → DATA_EXCEPTION (22000) — touched pool's (sku_id,
//!     location_id) has no posting_account_map row (§3.7/§4).
//!   MissingVarianceAccount → DATA_EXCEPTION (22000) — STD receipt with
//!     actual != standard but the pool's posting_account_map.variance_acct is NULL (§3.3).
//!   SpecificPoolOccupied   → INTEGRITY_CONSTRAINT_VIOLATION (23000) — a second
//!     receipt to a specific pool that already holds a unit; K=1 (§3.4).
//!     The staging drain reads 23000 as "not yet" and tries the entry again.
//!     Only these two errors can use it.
//!   SpecificQtyMismatch    → INVALID_PARAMETER_VALUE (22023) — a depletion for
//!     another quantity than a specific pool's whole layer (§3.4).
//!   Overflow               → NUMERIC_VALUE_OUT_OF_RANGE (22003) — BIGINT
//!     arithmetic overflowed during plan math (§3.0).

use ledger_core::LedgerError;
use pgrx::prelude::*;

#[allow(unreachable_code)]
pub(crate) fn raise_ledger_error(err: LedgerError) -> ! {
    let (code, detail) = match err {
        LedgerError::SpecificUnitMissing { .. } => (
            PgSqlErrorCode::ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION,
            "Only the receipt of a specific unit has its cost. Submit the receipt \
             first, or send this entry through ledger_inbox, where it waits.",
        ),
        LedgerError::MethodMismatch { .. } => (
            PgSqlErrorCode::ERRCODE_DATA_EXCEPTION,
            "A statement of its own posts each line of a FIFO, LIFO or WAC pool. This is a bug \
             in the dispatch.",
        ),
        LedgerError::UnknownPool(_) => (
            PgSqlErrorCode::ERRCODE_UNDEFINED_OBJECT,
            "The submission referenced a pool_id with no row in `pool`. Create \
             the pool before submitting lines against it.",
        ),
        LedgerError::MissingStandardCost { .. } => (
            PgSqlErrorCode::ERRCODE_DATA_EXCEPTION,
            "An STD pool, and a pool with the basis 'standard', needs a standard cost for its \
             (sku_id, location_id) on this date. Set it with ledger_change_standard_cost().",
        ),
        LedgerError::MissingPostingAccounts { .. } => (
            PgSqlErrorCode::ERRCODE_DATA_EXCEPTION,
            "Every touched pool's (sku_id, location_id) needs a posting_account_map \
             row resolving debit/credit (and the STD variance) accounts. Insert one and retry.",
        ),
        LedgerError::MissingVarianceAccount { .. } => (
            PgSqlErrorCode::ERRCODE_DATA_EXCEPTION,
            "An STD receipt whose actual cost differs from standard needs \
             posting_account_map.variance_acct set for the pool's (sku_id, location_id).",
        ),
        LedgerError::SpecificPoolOccupied { .. } => (
            PgSqlErrorCode::ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION,
            "A specific-method pool is K=1 and already holds a unit. Deplete it \
             before re-stocking, or use a distinct identity_key (a separate pool).",
        ),
        LedgerError::SpecificQtyMismatch { .. } => (
            PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
            "A specific-method layer is consumed whole. Deplete the full layer \
             qty, or track each unit in its own pool.",
        ),
        LedgerError::Overflow { .. } => (
            PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "BIGINT arithmetic overflowed. Reduce the quantity or the value.",
        ),
    };
    ereport!(ERROR, code, err.to_string(), detail);
    unreachable!()
}
