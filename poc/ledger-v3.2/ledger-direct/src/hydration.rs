//! Locked state for the lines that `ledger_core::plan_apply` plans (STD and
//! specific).
//!
//! These methods read a pool, plan, and then write, so each pool needs a mutex for
//! that span. The `pool` row is that mutex, because it always exists. The other
//! methods need no explicit lock: Postgres' own lock on the aggregate row serializes
//! their statements.

use chrono::{DateTime, Utc};
use ledger_core::{PoolMethod, PoolStateRow, Snapshot, StandardCost};
use pgrx::prelude::*;

/// Lock the `pool` rows in ascending id order until the transaction ends, so that
/// callers with common pools agree on the order. A caller takes these locks before
/// any commutative statement of the same transaction.
pub(crate) fn lock_pool_rows(pool_ids: &[i64]) -> Result<(), pgrx::spi::Error> {
    Spi::run_with_args(
        "SELECT id FROM pool WHERE id = ANY($1::bigint[]) ORDER BY id FOR UPDATE",
        &[pool_ids.to_vec().into()],
    )
}

/// Add the state that the pool-row locks protect to a snapshot that already has the
/// methods of its pools: the `pool_state` rows, and for the STD pools the standard
/// cost on `posted_at` and the later ones.
///
/// An STD pool without a standard cost gets no entry, and ledger-core raises
/// `MissingStandardCost`.
pub(crate) fn read_locked_state(
    snapshot: &mut Snapshot,
    posted_at: DateTime<Utc>,
) -> Result<(), pgrx::spi::Error> {
    let pools: Vec<i64> = snapshot.method_of.keys().copied().collect();
    let standard: Vec<i64> = snapshot
        .method_of
        .iter()
        .filter(|(_, method)| **method == PoolMethod::Std)
        .map(|(pool_id, _)| *pool_id)
        .collect();
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT pool_id, layer_id, qty, unit_cost, value_sum FROM pool_state \
              WHERE pool_id = ANY($1::bigint[]) ORDER BY pool_id, layer_id",
            None,
            &[pools.into()],
        )?;
        for row in rows {
            let pool_id: i64 = row.get(1)?.expect("pool_state.pool_id NOT NULL");
            snapshot.pools.entry(pool_id).or_default().push(PoolStateRow {
                layer_id: row.get(2)?.expect("pool_state.layer_id NOT NULL"),
                qty: row.get(3)?.expect("pool_state.qty NOT NULL"),
                unit_cost: row.get(4)?.expect("pool_state.unit_cost NOT NULL"),
                value_sum: row.get(5)?.expect("pool_state.value_sum NOT NULL"),
            });
        }
        if standard.is_empty() {
            return Ok(());
        }
        let rows = client.select(
            "SELECT p.id, standard_cost_at(p.sku_id, p.location_id, $2::timestamptz), NULL::bigint \
               FROM pool p WHERE p.id = ANY($1::bigint[]) \
             UNION ALL \
             SELECT p.id, later.unit_cost, \
                    (extract(epoch FROM later.start_at) * 1000000)::bigint \
               FROM pool p \
               JOIN LATERAL (SELECT DISTINCT ON (start_at) start_at, unit_cost \
                               FROM standard_cost \
                              WHERE sku_id = p.sku_id AND location_id = p.location_id \
                                AND start_at > $2::timestamptz \
                              ORDER BY start_at, id DESC) later ON true \
              WHERE p.id = ANY($1::bigint[]) \
              ORDER BY 1, 3 NULLS FIRST",
            None,
            &[standard.into(), posted_at.to_rfc3339().into()],
        )?;
        for row in rows {
            let pool_id: i64 = row.get(1)?.expect("pool.id NOT NULL");
            let Some(unit_cost) = row.get::<i64>(2)? else { continue };
            match row.get::<i64>(3)? {
                None => {
                    snapshot.standard_cost_of.insert(pool_id, unit_cost);
                }
                Some(micros) => {
                    let start_at = DateTime::from_timestamp_micros(micros)
                        .expect("the start of a standard cost is a finite date");
                    snapshot
                        .later_standards_of
                        .entry(pool_id)
                        .or_default()
                        .push(StandardCost { start_at, unit_cost });
                }
            }
        }
        Ok(())
    })
}
