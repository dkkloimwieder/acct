//! The commutative single-statement CTEs (SPIKE-B shape, design-v3.2 §3).
//!
//! Each statement folds the aggregate mutation + trx_line (+ posting_line for
//! WAC) into ONE kept-plan statement on PG's own tuple lock — no `pool_lock`
//! table, no sorted-acquisition protocol, no Rust round-trip. The derived
//! running-average unit_cost is computed in-statement via `banker_div`
//! (migration 0010, byte-faithful to `ledger_core::numeric::banker_div`).
//!
//! Data-modifying CTEs all execute even when unreferenced by the final SELECT;
//! the `FROM mv` / `FROM ins_tl` chaining makes every downstream write cascade
//! off the aggregate mutation.
//!
//! Five statements:
//! - WAC receipt / depletion — the cost leg posts. A depletion posts its
//!   share of the book value (design-v3.2 §3.3), and a temporary cost for the
//!   quantity that the stock does not cover. Both are estimates, which the
//!   recalc engine replaces (§5.1b).
//! - WAC value adjustment — adds a value to the aggregate, with no quantity.
//! - FIFO/LIFO receipt / depletion — alt-C appends (design-v3.1 §16): no posting_line
//!   (recalc posts the only cost legs), observed cost recorded on the line
//!   (running average, or the basis cost passed by the caller). The unit_cost
//!   derivation preserves the prior average whenever the new qty is <= 0
//!   (§3.6: no meaningful average into an unreplenished short position); the
//!   missing-aggregate case (depletion before any receipt) upserts the row at
//!   negative qty, with the standard cost as its average, or 0 if there is no
//!   standard cost.
//!
//! No statement refuses a quantity. The aggregate can go negative, and the period
//! close refuses a negative pool (design-v3.2 §7.1).
//!
//! All trx_line writes stamp the submission's posted_at (recalc-d D1).

use std::cell::RefCell;
use std::thread::LocalKey;

use pgrx::datum::DatumWithOid;
use pgrx::pg_sys::PgOid;
use pgrx::prelude::*;
use pgrx::spi::{OwnedPreparedStatement, SpiTupleTable};

type Int8 = i64;
type Text = String;

thread_local! {
    static PLAN_WAC_RECEIPT: RefCell<Option<OwnedPreparedStatement>> = const { RefCell::new(None) };
    static PLAN_WAC_DEPLETE: RefCell<Option<OwnedPreparedStatement>> = const { RefCell::new(None) };
    static PLAN_WAC_ADJUST: RefCell<Option<OwnedPreparedStatement>> = const { RefCell::new(None) };
    static PLAN_FL_RECEIPT: RefCell<Option<OwnedPreparedStatement>> = const { RefCell::new(None) };
    static PLAN_FL_DEPLETE: RefCell<Option<OwnedPreparedStatement>> = const { RefCell::new(None) };
}

/// $1 pool_id, $2 qty(>0), $3 unit_cost, $4 trx_id, $5 line_type, $6 line
/// source_id, $7 posted_at, $8 debit, $9 credit, $10 value, $11 shipment
/// line (NULL unless a transfer receipt). The value is the cost of the receipt,
/// and the unit cost is its rounded display. A pool that stays short keeps its
/// last average.
const WAC_RECEIPT: &str = "\
WITH mv AS ( \
  INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
  VALUES ($1, 0, $2, banker_div($10::numeric, $2), $10) \
  ON CONFLICT (pool_id, layer_id) DO UPDATE \
     SET qty       = pool_state.qty + $2, \
         value_sum = pool_state.value_sum + $10, \
         unit_cost = CASE WHEN pool_state.qty + $2 > 0 \
                          THEN banker_div(pool_state.value_sum::numeric + $10::numeric, pool_state.qty + $2) \
                          ELSE pool_state.unit_cost END \
  RETURNING 1 AS ok \
), \
ins_tl AS ( \
  INSERT INTO trx_line (trx_id, pool_id, line_type, source_id, qty, unit_cost, value_amount, shipment_line_id, posted_at) \
  SELECT $4, $1, $5::line_type, $6, $2, $3, $10, $11, $7::timestamptz FROM mv \
  RETURNING id \
), \
ins_pl AS ( \
  INSERT INTO posting_line (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
  SELECT ins_tl.id, 'inventory_receipt'::posting_event_type, $10, \
         $8, $9, $7::timestamptz FROM ins_tl \
) \
SELECT id FROM ins_tl";

/// $1 pool_id, $2 |qty|(>0), $3 trx_id, $4 line_type, $5 line source_id,
/// $6 posted_at, $7 debit (swapped pair), $8 credit, $9 cost by the pool's basis
/// (NULL for the running average), $10 standard cost (NULL if none).
///
/// The quantity that the stock covers takes value_sum * covered / qty, rounded
/// once, so it takes all the value if it empties the stock. The rest is a
/// shortage at a temporary cost: $9, or the last average. A pool without a row
/// has no average, so $10 stands in, or 0. The engine replaces the temporary cost
/// when a receipt fills the shortage, and it reads that cost from the line. So
/// the line of a short depletion records the temporary cost, and any other line
/// records the average for display.
///
/// value_sum is negative in a short pool. With stock on hand, it is negative only
/// until the engine makes the earlier costs final. No quantity costs less than
/// zero, so the share stops at zero (trx_line also CHECKs unit_cost >= 0).
const WAC_DEPLETE: &str = "\
WITH mv AS ( \
  INSERT INTO pool_state AS ps (pool_id, layer_id, qty, unit_cost, value_sum) \
  VALUES ($1, 0, 0 - $2, GREATEST(COALESCE($9, $10, 0), 0), \
          (0 - $2::numeric * GREATEST(COALESCE($9, $10, 0), 0))::bigint) \
  ON CONFLICT (pool_id, layer_id) DO UPDATE \
     SET qty       = ps.qty - $2, \
         value_sum = CASE WHEN ps.qty >= $2 \
                          THEN ps.value_sum - GREATEST(banker_div(ps.value_sum::numeric * $2::numeric, ps.qty), 0) \
                          ELSE (ps.value_sum::numeric \
                                - CASE WHEN ps.qty > 0 THEN GREATEST(ps.value_sum, 0) ELSE 0 END \
                                - ($2 - GREATEST(ps.qty, 0))::numeric \
                                  * GREATEST(COALESCE($9, ps.unit_cost), 0))::bigint END, \
         unit_cost = CASE WHEN ps.qty > $2 \
                          THEN banker_div(ps.value_sum::numeric \
                                          - GREATEST(banker_div(ps.value_sum::numeric * $2::numeric, ps.qty), 0)::numeric, \
                                          ps.qty - $2) \
                          ELSE ps.unit_cost END \
  RETURNING GREATEST(CASE WHEN old.qty >= $2 THEN old.unit_cost \
                          ELSE COALESCE($9, old.unit_cost, $10, 0) END, 0) AS observed, \
            COALESCE(old.value_sum, 0) - new.value_sum AS amount \
), \
ins_tl AS ( \
  INSERT INTO trx_line (trx_id, pool_id, line_type, source_id, qty, unit_cost, source_trx_line_id, posted_at) \
  SELECT $3, $1, $4::line_type, $5, 0 - $2, mv.observed, NULL::bigint, $6::timestamptz FROM mv \
  RETURNING id \
), \
ins_pl AS ( \
  INSERT INTO posting_line (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
  SELECT ins_tl.id, 'inventory_depletion'::posting_event_type, \
         mv.amount, $7, $8, $6::timestamptz FROM ins_tl, mv \
) \
SELECT id FROM ins_tl";

/// $1 pool_id, $2 signed value, $3 trx_id, $4 line_type, $5 line source_id,
/// $6 posted_at, $7 debit, $8 credit (swapped for a negative value). The new
/// average is an estimate for the next issues. The recalc engine gives the value
/// to the whole range.
const WAC_ADJUST: &str = "\
WITH mv AS ( \
  INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
  VALUES ($1, 0, 0, 0, $2) \
  ON CONFLICT (pool_id, layer_id) DO UPDATE \
     SET value_sum = pool_state.value_sum + $2, \
         unit_cost = CASE WHEN pool_state.qty > 0 \
                          THEN banker_div(pool_state.value_sum::numeric + $2::numeric, pool_state.qty) \
                          ELSE pool_state.unit_cost END \
  RETURNING 1 AS ok \
), \
ins_tl AS ( \
  INSERT INTO trx_line (trx_id, pool_id, line_type, source_id, qty, unit_cost, value_amount, posted_at) \
  SELECT $3, $1, $4::line_type, $5, 0, 0, $2, $6::timestamptz FROM mv \
  RETURNING id \
), \
ins_pl AS ( \
  INSERT INTO posting_line (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
  SELECT ins_tl.id, 'adjustment'::posting_event_type, abs($2), $7, $8, $6::timestamptz FROM ins_tl \
) \
SELECT id FROM ins_tl";

/// $1 pool_id, $2 qty(>0), $3 unit_cost, $4 trx_id, $5 line_type, $6 line
/// source_id, $7 posted_at, $8 shipment line (NULL unless a transfer receipt), $9
/// value. No posting_line (alt C); the unit_cost derivation
/// preserves the prior average when the receipt lands on a still-short pool
/// (new qty <= 0).
const FL_RECEIPT: &str = "\
WITH mv AS ( \
  INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
  VALUES ($1, 0, $2, $3, $9) \
  ON CONFLICT (pool_id, layer_id) DO UPDATE \
     SET qty       = pool_state.qty + $2, \
         value_sum = pool_state.value_sum + $9, \
         unit_cost = CASE WHEN pool_state.qty + $2 > 0 \
                          THEN banker_div(pool_state.value_sum::numeric + $9::numeric, \
                                          pool_state.qty + $2) \
                          ELSE pool_state.unit_cost END \
  RETURNING 1 AS ok \
), \
ins_tl AS ( \
  INSERT INTO trx_line (trx_id, pool_id, line_type, source_id, qty, unit_cost, value_amount, shipment_line_id, posted_at) \
  SELECT $4, $1, $5::line_type, $6, $2, $3, $9, $8, $7::timestamptz FROM mv \
  RETURNING id \
) \
SELECT id FROM ins_tl";

/// $1 pool_id, $2 |qty|(>0), $3 observed cost by the pool's basis (NULL for
/// the running average), $4 trx_id, $5 line_type, $6 line source_id, $7
/// posted_at, $8 standard cost (NULL if none). Unconditional: no qty gate — the
/// aggregate goes negative and is flagged (design-v3.1 §16). A depletion with
/// no aggregate row yet upserts one at negative qty. There is no average to
/// observe then (`old` is the NULL row on the insert arm), so $8 stands in, or
/// 0. The row keeps that cost as its average until stock arrives. No
/// posting_line.
///
/// The observed cost clamps at 0 (GREATEST): a short pool replenished with
/// less value than it shorted can cross back to positive qty with a NEGATIVE
/// book value, driving the derived average negative — a flagged, nonsensical
/// state with no meaningful observation basis (trx_line CHECKs unit_cost >= 0;
/// recalc assigns the authoritative cost). The clamped cost also drives the
/// value_sum decrement — on BOTH arms, so the missing-row upsert can never
/// move value_sum by a cost the line does not record — keeping value_sum ==
/// Σ receipt values − Σ issue qty×recorded-cost. An emptied pool can therefore hold
/// a value until the engine corrects its issues, and that value is exactly what the
/// corrections remove. (Negative standard
/// costs are additionally unrepresentable: `standard_cost` CHECKs
/// unit_cost >= 0.)
const FL_DEPLETE: &str = "\
WITH mv AS ( \
  INSERT INTO pool_state (pool_id, layer_id, qty, unit_cost, value_sum) \
  VALUES ($1, 0, 0 - $2, GREATEST(COALESCE($3, $8, 0), 0), \
          (($2::numeric * GREATEST(COALESCE($3, $8, 0), 0)::numeric) * -1)::bigint) \
  ON CONFLICT (pool_id, layer_id) DO UPDATE \
     SET qty       = pool_state.qty - $2, \
         value_sum = (pool_state.value_sum::numeric \
                      - $2::numeric * GREATEST(COALESCE($3, pool_state.unit_cost), 0)::numeric)::bigint, \
         unit_cost = CASE WHEN pool_state.qty - $2 > 0 \
                          THEN banker_div(pool_state.value_sum::numeric \
                                          - $2::numeric * GREATEST(COALESCE($3, pool_state.unit_cost), 0)::numeric, \
                                          pool_state.qty - $2) \
                          ELSE pool_state.unit_cost END \
  RETURNING GREATEST(COALESCE($3, old.unit_cost, $8, 0), 0) AS applied_uc \
), \
ins_tl AS ( \
  INSERT INTO trx_line (trx_id, pool_id, line_type, source_id, qty, unit_cost, source_trx_line_id, posted_at) \
  SELECT $4, $1, $5::line_type, $6, 0 - $2, mv.applied_uc, NULL::bigint, $7::timestamptz FROM mv \
  RETURNING id \
) \
SELECT id FROM ins_tl";

/// Run a kept-plan CTE and read back the single trx_line.id.
fn run_cte(
    slot: &'static LocalKey<RefCell<Option<OwnedPreparedStatement>>>,
    sql: &str,
    arg_oids: &[PgOid],
    args: &[DatumWithOid<'_>],
) -> Result<Option<i64>, pgrx::spi::Error> {
    Spi::connect_mut(|client| {
        slot.with_borrow_mut(|opt| -> Result<(), pgrx::spi::Error> {
            if opt.is_none() {
                *opt = Some(client.prepare_mut(sql, arg_oids)?.keep());
            }
            Ok(())
        })?;
        slot.with_borrow(|opt| {
            let plan = opt.as_ref().expect("plan prepared above");
            let mut table: SpiTupleTable = client.update(plan, None, args)?;
            Ok(match table.next() {
                Some(row) => row.get::<i64>(1)?,
                None => None,
            })
        })
    })
}

pub(crate) fn wac_receipt(
    pool_id: i64,
    qty: i64,
    unit_cost: i64,
    value: i64,
    shipment_line_id: Option<i64>,
    trx_id: i64,
    line_type: &str,
    line_source_id: Option<i64>,
    posted_at_rfc3339: &str,
    debit: i64,
    credit: i64,
) -> Result<Option<i64>, pgrx::spi::Error> {
    let args: [DatumWithOid<'_>; 11] = [
        pool_id.into(),
        qty.into(),
        unit_cost.into(),
        trx_id.into(),
        line_type.to_string().into(),
        line_source_id.into(),
        posted_at_rfc3339.to_string().into(),
        debit.into(),
        credit.into(),
        value.into(),
        shipment_line_id.into(),
    ];
    run_cte(
        &PLAN_WAC_RECEIPT,
        WAC_RECEIPT,
        &pgrx::oids_of![Int8, Int8, Int8, Int8, Text, Int8, Text, Int8, Int8, Int8, Int8],
        &args,
    )
}

pub(crate) fn wac_deplete(
    pool_id: i64,
    abs_qty: i64,
    trx_id: i64,
    line_type: &str,
    line_source_id: Option<i64>,
    posted_at_rfc3339: &str,
    debit: i64,
    credit: i64,
    basis_cost: Option<i64>,
    standard_cost: Option<i64>,
) -> Result<Option<i64>, pgrx::spi::Error> {
    let args: [DatumWithOid<'_>; 10] = [
        pool_id.into(),
        abs_qty.into(),
        trx_id.into(),
        line_type.to_string().into(),
        line_source_id.into(),
        posted_at_rfc3339.to_string().into(),
        debit.into(),
        credit.into(),
        basis_cost.into(),
        standard_cost.into(),
    ];
    run_cte(
        &PLAN_WAC_DEPLETE,
        WAC_DEPLETE,
        &pgrx::oids_of![Int8, Int8, Int8, Text, Int8, Text, Int8, Int8, Int8, Int8],
        &args,
    )
}

pub(crate) fn wac_adjust(
    pool_id: i64,
    value: i64,
    trx_id: i64,
    line_type: &str,
    line_source_id: Option<i64>,
    posted_at_rfc3339: &str,
    debit: i64,
    credit: i64,
) -> Result<Option<i64>, pgrx::spi::Error> {
    let args: [DatumWithOid<'_>; 8] = [
        pool_id.into(),
        value.into(),
        trx_id.into(),
        line_type.to_string().into(),
        line_source_id.into(),
        posted_at_rfc3339.to_string().into(),
        debit.into(),
        credit.into(),
    ];
    run_cte(
        &PLAN_WAC_ADJUST,
        WAC_ADJUST,
        &pgrx::oids_of![Int8, Int8, Int8, Text, Int8, Text, Int8, Int8],
        &args,
    )
}

pub(crate) fn fl_receipt(
    pool_id: i64,
    qty: i64,
    unit_cost: i64,
    value: i64,
    shipment_line_id: Option<i64>,
    trx_id: i64,
    line_type: &str,
    line_source_id: Option<i64>,
    posted_at_rfc3339: &str,
) -> Result<Option<i64>, pgrx::spi::Error> {
    let args: [DatumWithOid<'_>; 9] = [
        pool_id.into(),
        qty.into(),
        unit_cost.into(),
        trx_id.into(),
        line_type.to_string().into(),
        line_source_id.into(),
        posted_at_rfc3339.to_string().into(),
        shipment_line_id.into(),
        value.into(),
    ];
    run_cte(
        &PLAN_FL_RECEIPT,
        FL_RECEIPT,
        &pgrx::oids_of![Int8, Int8, Int8, Int8, Text, Int8, Text, Int8, Int8],
        &args,
    )
}

pub(crate) fn fl_deplete(
    pool_id: i64,
    abs_qty: i64,
    basis_cost: Option<i64>,
    standard_cost: Option<i64>,
    trx_id: i64,
    line_type: &str,
    line_source_id: Option<i64>,
    posted_at_rfc3339: &str,
) -> Result<Option<i64>, pgrx::spi::Error> {
    let args: [DatumWithOid<'_>; 8] = [
        pool_id.into(),
        abs_qty.into(),
        basis_cost.into(),
        trx_id.into(),
        line_type.to_string().into(),
        line_source_id.into(),
        posted_at_rfc3339.to_string().into(),
        standard_cost.into(),
    ];
    run_cte(
        &PLAN_FL_DEPLETE,
        FL_DEPLETE,
        &pgrx::oids_of![Int8, Int8, Int8, Int8, Text, Int8, Text, Int8],
        &args,
    )
}
