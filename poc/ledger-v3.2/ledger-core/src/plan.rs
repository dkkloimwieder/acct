//! PlanResult: output of `plan_apply`.
//!
//! Three parallel vectors plus indices: `trx_lines` (rows to INSERT into
//! trx_line), `pool_state_mutations` (applied after trx_line INSERTs land),
//! `posting_lines` (journal rows; `trx_line_idx` resolves to the real trx_line.id
//! from INSERT ... RETURNING). There is no per-pool trx_seq — within-pool
//! identity ordering uses trx_line.id (PG identity), assigned at INSERT; the
//! recalc engine orders by business time `(pool_id, posted_at, id)` (R-1).
//! design-v3.1 §2.2 / design-v3.2 §2.

use std::collections::HashSet;

use chrono::{DateTime, Utc};

/// Mirror of the hot-path subset of the SQL `line_type` enum (design-v3.1 §2.1).
/// The SQL enum also has `cost_adjustment_line`, which only the recalc engine, the
/// close and a standard cost change write, each in its own SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LineType {
    PoReceiptLine,
    WoOutput,
    WoBackflush,
    WoScrap,
    InvAdjustmentLine,
    TransferShipmentLine,
    TransferReceiptLine,
    ManualAdjustmentLine,
    RevaluationLine,
}

impl LineType {
    /// SQL `line_type` text. Stable contract — labels must exist in the SQL enum
    /// (migration 0001).
    pub fn as_sql(self) -> &'static str {
        match self {
            LineType::PoReceiptLine => "po_receipt_line",
            LineType::WoOutput => "wo_output",
            LineType::WoBackflush => "wo_backflush",
            LineType::WoScrap => "wo_scrap",
            LineType::InvAdjustmentLine => "inv_adjustment_line",
            LineType::TransferShipmentLine => "transfer_shipment_line",
            LineType::TransferReceiptLine => "transfer_receipt_line",
            LineType::ManualAdjustmentLine => "manual_adjustment_line",
            LineType::RevaluationLine => "revaluation_line",
        }
    }

    /// The inverse of [`as_sql`](Self::as_sql). None for any other text.
    pub fn from_sql(text: &str) -> Option<Self> {
        Some(match text {
            "po_receipt_line" => LineType::PoReceiptLine,
            "wo_output" => LineType::WoOutput,
            "wo_backflush" => LineType::WoBackflush,
            "wo_scrap" => LineType::WoScrap,
            "inv_adjustment_line" => LineType::InvAdjustmentLine,
            "transfer_shipment_line" => LineType::TransferShipmentLine,
            "transfer_receipt_line" => LineType::TransferReceiptLine,
            "manual_adjustment_line" => LineType::ManualAdjustmentLine,
            "revaluation_line" => LineType::RevaluationLine,
            _ => return None,
        })
    }
}

/// The labels of the SQL `posting_event_type` enum that `plan_apply` posts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostingEventType {
    InventoryReceipt,
    InventoryDepletion,
    Variance,
    Revaluation,
}

impl PostingEventType {
    /// SQL `posting_event_type` text. Stable contract — labels must exist in the
    /// SQL enum (migration 0001).
    pub fn as_sql(self) -> &'static str {
        match self {
            PostingEventType::InventoryReceipt => "inventory_receipt",
            PostingEventType::InventoryDepletion => "inventory_depletion",
            PostingEventType::Variance => "variance",
            PostingEventType::Revaluation => "revaluation",
        }
    }
}

/// One line from a caller's submission. Input to `plan_apply`.
///
/// Posting accounts (debit/credit, and the STD variance account) are NOT on the
/// line — the ledger resolves them from `posting_account_map` keyed on the pool's
/// `(sku_id, location_id)`, hydrated into `Snapshot::posting_accounts_of` (§3.7).
/// `line_type` selects which operation's account pair applies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrxLineRequest {
    pub pool_id: i64,
    pub line_type: LineType,
    pub source_id: Option<i64>,
    /// Signed: positive = receipt, negative = depletion.
    pub qty: i64,
    /// The total value of a receipt, or the signed value of a manual adjustment.
    /// 0 on a depletion, which takes its cost from the pool.
    pub value: i64,
    /// The shipment that a transfer receipt receives. None on other lines.
    pub shipment_line_id: Option<i64>,
}

/// One row to INSERT into trx_line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrxLineOutput {
    pub pool_id: i64,
    /// Signed (positive receipt / negative depletion).
    pub qty: i64,
    /// Recorded cost: the standard cost for STD. For specific, value divided by
    /// quantity on a receipt, and the layer's cost on a depletion.
    pub unit_cost: i64,
    /// The total value of a receipt. None on a depletion.
    pub value: Option<i64>,
    /// Set only for depletions against a specific receipt layer (specific-id):
    /// the originating receipt's trx_line.id (= the layer's `layer_id`). NULL for
    /// STD.
    pub source_trx_line_id: Option<i64>,
    pub line_type: LineType,
    pub source_id: Option<i64>,
    pub shipment_line_id: Option<i64>,
}

/// A mutation to apply to pool_state after the trx_line INSERTs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolStateMutation {
    /// Aggregate row (`layer_id = 0`).
    /// `INSERT ... ON CONFLICT (pool_id, layer_id) DO UPDATE SET qty, unit_cost,
    /// value_sum`. `unit_cost` is the derived running average `value_sum/qty`;
    /// `value_sum` is the authoritative cumulative book value (acct-0qps).
    UpsertAggregate {
        pool_id: i64,
        qty: i64,
        unit_cost: i64,
        value_sum: i64,
    },
    /// New materialized layer (specific receipt). The layer's `layer_id` is the
    /// receipt's trx_line.id, unknown until INSERT — `layer_trx_line_idx` indexes
    /// into `PlanResult.trx_lines`; the caller resolves it from RETURNING.
    /// `value_sum` is the value of the receipt, and `unit_cost` is derived from it.
    InsertLayer {
        pool_id: i64,
        layer_trx_line_idx: usize,
        qty: i64,
        unit_cost: i64,
        value_sum: i64,
    },
    /// Materialized layer fully consumed (specific depletion): `DELETE` the row.
    DeleteLayer {
        pool_id: i64,
        layer_id: i64,
    },
}

/// One row to INSERT into posting_line. `trx_line_idx` indexes into
/// `PlanResult.trx_lines`; the caller resolves it to the real trx_line.id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingLineRequest {
    pub trx_line_idx: usize,
    pub event_type: PostingEventType,
    pub amount: i64,
    pub debit_account: i64,
    pub credit_account: i64,
    pub posted_at: DateTime<Utc>,
}

/// Output of a plan_apply entry point. Caller bulk-writes in FK order:
/// trx → trx_line (RETURNING id) → pool_state → posting_line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanResult {
    pub trx_lines: Vec<TrxLineOutput>,
    pub pool_state_mutations: Vec<PoolStateMutation>,
    pub posting_lines: Vec<PostingLineRequest>,
}

impl PlanResult {
    /// Collapse `UpsertAggregate` mutations to at most one per pool, keeping the
    /// LAST. Each `UpsertAggregate` carries the full post-line aggregate state
    /// (totals, not a delta), and lines mutate the snapshot in place, so the last mutation for a pool already reflects every earlier line on it.
    /// `InsertLayer` / `DeleteLayer` (specific, `layer_id != 0`) are kept in order.
    ///
    /// Without this, a single submission with two lines on the same pool emits
    /// duplicate `(pool_id, layer_id = 0)` rows, and a bulk
    /// `INSERT ... ON CONFLICT (pool_id, layer_id) DO UPDATE` apply step rejects
    /// the batch ("ON CONFLICT DO UPDATE command cannot affect row a second
    /// time"). SPI callers that bulk-apply mutations call this first.
    pub fn coalesce_aggregates(&mut self) {
        let mut seen = HashSet::new();
        let mut kept: Vec<PoolStateMutation> = std::mem::take(&mut self.pool_state_mutations)
            .into_iter()
            .rev()
            .filter(|m| match m {
                PoolStateMutation::UpsertAggregate { pool_id, .. } => seen.insert(*pool_id),
                _ => true,
            })
            .collect();
        kept.reverse();
        self.pool_state_mutations = kept;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_type_text_goes_both_ways() {
        for text in [
            "po_receipt_line",
            "wo_output",
            "wo_backflush",
            "wo_scrap",
            "inv_adjustment_line",
            "transfer_shipment_line",
            "transfer_receipt_line",
            "manual_adjustment_line",
            "revaluation_line",
        ] {
            assert_eq!(LineType::from_sql(text).map(LineType::as_sql), Some(text));
        }
        for text in ["", "PO_RECEIPT_LINE", "cost_adjustment_line"] {
            assert_eq!(LineType::from_sql(text), None);
        }
    }
}
