//! LedgerError: closed enum of failure modes returned by `plan_apply`.

use crate::method::PoolMethod;

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum LedgerError {
    /// Depletion would drive aggregate qty below zero on a strict-method pool.
    /// WAC/STD/specific keep their synchronous qty gate (design-v3.2 §3); the
    /// negative-allowed flagged posture (design-v3.1 §16) applies to FIFO/LIFO
    /// appends, which never dispatch here.
    #[error("insufficient inventory: pool={pool_id} requested={requested} available={available}")]
    InsufficientInventory {
        pool_id: i64,
        requested: i64,
        available: i64,
    },

    /// A method was dispatched to the wrong handler. Surfaces when something
    /// routes a FIFO/LIFO pool to `plan_apply` — their costing belongs to the
    /// recalc engine (design-v3.2 §5), not the hot-path dispatcher.
    #[error("method mismatch: pool={pool_id} expected={expected:?} got={got:?}")]
    MethodMismatch {
        pool_id: i64,
        expected: PoolMethod,
        got: PoolMethod,
    },

    /// The submission referenced a pool not present in the snapshot.
    #[error("snapshot missing pool_id={0}")]
    UnknownPool(i64),

    /// An STD pool (or a 'standard'-basis FIFO/LIFO pool) was referenced but no
    /// standard_cost row exists for its (sku_id, location_id). Configuration
    /// error; fail loud (§2.2, §3.3).
    #[error("missing standard cost: sku={sku_id} location={location_id}")]
    MissingStandardCost { sku_id: i64, location_id: i64 },

    /// A line was submitted for a pool whose (sku_id, location_id) has no
    /// `posting_account_map` row. The ledger resolves debit/credit (and the STD
    /// variance account) from that table (§3.7); a missing row is a configuration
    /// error. Every line posts a journal row, so this surfaces for any touched
    /// pool that lacks config — fail loud.
    #[error("missing posting accounts: sku={sku_id} location={location_id}")]
    MissingPostingAccounts { sku_id: i64, location_id: i64 },

    /// An STD receipt's actual cost differs from standard, but the pool's
    /// `posting_account_map.variance_acct` is NULL — no account to absorb the
    /// purchase-price variance (§3.3). Configuration error; fail loud.
    #[error("missing variance account for STD pool={pool_id} (posting_account_map.variance_acct is NULL)")]
    MissingVarianceAccount { pool_id: i64 },

    /// A receipt targeted a specific-method pool that already holds a
    /// materialized unit. The specific method is K=1 — one layer per pool
    /// (§3.4) — so a second receipt while the pool is stocked would create a
    /// co-existing layer that breaks single-layer depletion. Deplete the unit
    /// first, or use a distinct identity_key (a separate pool).
    #[error("specific pool {pool_id} already holds a unit (qty={existing_qty}); K=1 forbids a second receipt")]
    SpecificPoolOccupied { pool_id: i64, existing_qty: i64 },

    /// A depletion asked for part of a specific pool's layer. The layer is one
    /// unit and leaves the pool whole (§3.4); removing it for a smaller qty
    /// would strand the remainder.
    #[error("partial depletion of specific pool {pool_id}: requested={requested} layer_qty={layer_qty}")]
    SpecificPartialDepletion { pool_id: i64, requested: i64, layer_qty: i64 },

    #[error("arithmetic overflow: {detail}")]
    Overflow { detail: String },
}
