//! `ledger_change_standard_cost` — a new standard cost and its postings
//! (design-v3.2 §5.1e).
//!
//! The new cost is valid from `start_at` to the next change. With
//! `delta = new - old` on that range, the function posts:
//!
//!   - on `start_at`: `stock * delta` to the revaluation accounts
//!   - on the next change, if there is one: `-stock * delta`, because that
//!     change now starts from the new cost
//!   - for each entry in the range, on its own date: `qty * delta`, against the
//!     cost account of an issue or the variance account of a receipt
//!   - for each receipt of a shipment in the range, on the date of the receipt:
//!     the same difference, from transit to the variance account
//!
//! Every amount is a whole multiple of a quantity, so nothing needs rounding.
//!
//! Locks, in this order: the `pool` table in SHARE mode, which keeps a new pool
//! of the item out; the pool rows, as in the submit path; the shipments in the
//! range, as in `submit::require_shipments`. A receipt that commits before the
//! shipment lock is visible to the correction, and a later receipt reads the new
//! cost. A submission that holds a shipment and then waits for a pool row of the
//! same item and location can form a deadlock with a change. Postgres stops one
//! of the two.

use chrono::{DateTime, Utc};
use ledger_core::LedgerError;
use ledger_spi_common::bulk_write;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::ledger_error_map::raise_ledger_error;
use crate::submit::{bail, require_read_committed};

/// Make `unit_cost` the standard cost of an item at a location from `start_at`
/// (RFC3339). Returns the id of the `standard_cost` row.
///
/// `start_at` is any time in an open period up to now. A second change with the
/// same start replaces the first. The first standard cost of an item at a location
/// has no start: it is valid for all dates, and `start_at` has no effect.
#[pg_extern]
fn ledger_change_standard_cost(
    sku_id: i64,
    location_id: i64,
    unit_cost: i64,
    start_at: &str,
) -> i64 {
    require_read_committed("ledger_change_standard_cost");
    let start_at: DateTime<Utc> = match DateTime::parse_from_rfc3339(start_at) {
        Ok(t) => t.with_timezone(&Utc),
        Err(e) => bail(
            PgSqlErrorCode::ERRCODE_INVALID_DATETIME_FORMAT,
            format!("ledger_change_standard_cost: start_at not RFC3339: {e}"),
        ),
    };
    change(sku_id, location_id, unit_cost, start_at).unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_change_standard_cost: {e}"),
        )
    })
}

fn change(
    sku_id: i64,
    location_id: i64,
    unit_cost: i64,
    start_at: DateTime<Utc>,
) -> Result<i64, pgrx::spi::Error> {
    let start = start_at.to_rfc3339();
    Spi::run("LOCK TABLE pool IN SHARE MODE")?;
    let pools: Vec<i64> = ids(
        "SELECT id FROM pool WHERE sku_id = $1 AND location_id = $2 AND method = 'std' \
          ORDER BY id FOR UPDATE",
        &[sku_id.into(), location_id.into()],
    )?;

    let (old, next) = Spi::connect_mut(|client| {
        let t = client
            .update(
                "SELECT standard_cost_at($1, $2, $3::timestamptz), \
                        (SELECT min(start_at) FROM standard_cost \
                          WHERE sku_id = $1 AND location_id = $2 AND start_at > $3::timestamptz)",
                None,
                &[sku_id.into(), location_id.into(), start.clone().into()],
            )?
            .first();
        Ok::<_, pgrx::spi::Error>((t.get::<i64>(1)?, t.get::<TimestampWithTimeZone>(2)?))
    })?;
    let row_start = if old.is_some() { start.as_str() } else { "-infinity" };
    let id = ids(
        "INSERT INTO standard_cost (sku_id, location_id, unit_cost, start_at) \
         VALUES ($1, $2, $3, $4::timestamptz) RETURNING id",
        &[sku_id.into(), location_id.into(), unit_cost.into(), row_start.into()],
    )?[0];
    let Some(old) = old else { return Ok(id) };
    if pools.is_empty() {
        return Ok(id);
    }

    let trx_id = bulk_write::insert_trx("revaluation_run", id, start_at)?
        .expect("a new standard_cost row has a new id");
    let delta = unit_cost - old;
    let shipments = ids(
        "SELECT id FROM trx_line \
          WHERE pool_id = ANY($1::bigint[]) AND line_type = 'transfer_shipment_line' \
            AND posted_at >= $2::timestamptz AND ($3 IS NULL OR posted_at < $3) \
          ORDER BY id FOR NO KEY UPDATE",
        &[pools.clone().into(), start.clone().into(), next.into()],
    )?;
    if delta != 0 {
        require_variance_accounts(&pools, &shipments)?;
    }

    // The stock at a date is the stock now, less the entries from that date on.
    Spi::run_with_args(
        "WITH stock AS ( \
            SELECT p.id AS pool_id, p.sku_id, p.location_id, \
                   COALESCE((SELECT qty FROM pool_state \
                              WHERE pool_id = p.id AND layer_id = 0), 0) - at_start.qty AS start_qty, \
                   COALESCE((SELECT qty FROM pool_state \
                              WHERE pool_id = p.id AND layer_id = 0), 0) - at_start.next_qty AS next_qty \
              FROM pool p \
              JOIN LATERAL (SELECT COALESCE(sum(t.qty), 0) AS qty, \
                                   COALESCE(sum(t.qty) FILTER (WHERE t.posted_at >= $5), 0) AS next_qty \
                              FROM trx_line t \
                             WHERE t.pool_id = p.id AND t.line_type <> 'cost_adjustment_line' \
                               AND t.posted_at >= $4::timestamptz) at_start ON true \
             WHERE p.id = ANY($1::bigint[]) \
         ), line AS ( \
            INSERT INTO trx_line (trx_id, pool_id, line_type, qty, unit_cost, posted_at) \
            SELECT $2, pool_id, 'revaluation_line', 0, $3, $4::timestamptz \
              FROM stock ORDER BY pool_id \
            RETURNING id, pool_id \
         ) \
         INSERT INTO posting_line \
                (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
         SELECT line.id, 'revaluation', abs(leg.value)::bigint, \
                CASE WHEN leg.value > 0 THEN m.revaluation_debit ELSE m.revaluation_credit END, \
                CASE WHEN leg.value > 0 THEN m.revaluation_credit ELSE m.revaluation_debit END, \
                leg.posted_at \
           FROM stock s \
           JOIN line ON line.pool_id = s.pool_id \
           LEFT JOIN posting_account_map m \
             ON m.sku_id = s.sku_id AND m.location_id = s.location_id \
           JOIN LATERAL (VALUES ($4::timestamptz, s.start_qty * $6::numeric), \
                                ($5, -s.next_qty * $6::numeric)) AS leg(posted_at, value) \
             ON leg.value <> 0 AND leg.posted_at IS NOT NULL",
        &[
            pools.clone().into(),
            trx_id.into(),
            unit_cost.into(),
            start.clone().into(),
            next.into(),
            delta.into(),
        ],
    )?;
    if delta == 0 {
        return Ok(id);
    }

    // The entries of the range. `value` is the change of the stock value.
    correct(
        "SELECT t.id, t.pool_id, t.qty, t.posted_at, t.qty * $3::numeric AS value, \
                CASE WHEN t.qty > 0 THEN g.debit_account ELSE g.credit_account END AS up, \
                CASE WHEN t.qty > 0 THEN m.variance_acct ELSE g.debit_account END AS down \
           FROM trx_line t \
           JOIN posting_line g ON g.trx_line_id = t.id \
                AND g.event_type IN ('inventory_receipt', 'inventory_depletion') \
           JOIN pool p ON p.id = t.pool_id \
           LEFT JOIN posting_account_map m \
             ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
          WHERE t.pool_id = ANY($4::bigint[]) \
            AND t.posted_at >= $5::timestamptz AND ($6 IS NULL OR t.posted_at < $6)",
        &[
            trx_id.into(),
            unit_cost.into(),
            delta.into(),
            pools.clone().into(),
            start.into(),
            next.into(),
        ],
    )?;
    // The receipts of the shipments. `value` is the change of the variance.
    correct(
        "SELECT t.id, t.pool_id, t.qty, t.posted_at, t.qty * $3::numeric AS value, \
                m.variance_acct AS up, g.credit_account AS down \
           FROM trx_line t \
           JOIN posting_line g ON g.trx_line_id = t.id AND g.event_type = 'inventory_receipt' \
           JOIN pool p ON p.id = t.pool_id \
           LEFT JOIN posting_account_map m \
             ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
          WHERE t.shipment_line_id = ANY($4::bigint[])",
        &[trx_id.into(), unit_cost.into(), delta.into(), shipments.into()],
    )?;

    if next.is_none() {
        Spi::run_with_args(
            "UPDATE pool_state SET unit_cost = $2, value_sum = (qty * $2::numeric)::bigint \
              WHERE pool_id = ANY($1::bigint[]) AND layer_id = 0",
            &[pools.into(), unit_cost.into()],
        )?;
    }
    Ok(id)
}

/// Write one `cost_adjustment_line` with its posting for each row of `entries`, a
/// query with the columns `id, pool_id, qty, posted_at, value, up, down`. A
/// positive value debits `up`. The first arguments are the trx, the new standard
/// cost and its difference from the old one. As in the recalc engine, the line carries the time
/// of the run, and the posting carries the date of the entry.
fn correct(
    entries: &str,
    args: &[DatumWithOid<'_>],
) -> Result<(), pgrx::spi::Error> {
    Spi::run_with_args(
        &format!(
            "WITH entry AS ({entries}), line AS ( \
                INSERT INTO trx_line \
                       (trx_id, pool_id, line_type, qty, unit_cost, source_trx_line_id, posted_at) \
                SELECT $1, pool_id, 'cost_adjustment_line', qty, $2, id, now() \
                  FROM entry ORDER BY id \
                RETURNING id, source_trx_line_id \
             ) \
             INSERT INTO posting_line \
                    (trx_line_id, event_type, amount, debit_account, credit_account, posted_at) \
             SELECT line.id, 'cost_adjustment', abs(e.value)::bigint, \
                    CASE WHEN e.value > 0 THEN e.up ELSE e.down END, \
                    CASE WHEN e.value > 0 THEN e.down ELSE e.up END, \
                    e.posted_at \
               FROM entry e JOIN line ON line.source_trx_line_id = e.id"
        ),
        args,
    )
}

/// A correction of a receipt needs the variance account of its location: the
/// pools of the change, and the pools that received their shipments.
fn require_variance_accounts(pools: &[i64], shipments: &[i64]) -> Result<(), pgrx::spi::Error> {
    let missing = Spi::connect(|client| {
        let mut t = client.select(
            "SELECT p.id FROM pool p \
               JOIN posting_account_map m ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
              WHERE m.variance_acct IS NULL AND p.method = 'std' \
                AND (p.id = ANY($1::bigint[]) \
                     OR p.id IN (SELECT pool_id FROM trx_line \
                                  WHERE shipment_line_id = ANY($2::bigint[]))) \
              ORDER BY p.id LIMIT 1",
            None,
            &[pools.to_vec().into(), shipments.to_vec().into()],
        )?;
        t.next().map_or(Ok(None), |row| row.get::<i64>(1))
    })?;
    if let Some(pool_id) = missing {
        raise_ledger_error(LedgerError::MissingVarianceAccount { pool_id });
    }
    Ok(())
}

/// The bigint values of the first column. Runs as a write, so that it sees the
/// rows that committed while an earlier statement waited for a lock.
fn ids(
    sql: &str,
    args: &[DatumWithOid<'_>],
) -> Result<Vec<i64>, pgrx::spi::Error> {
    Spi::connect_mut(|client| {
        client
            .update(sql, None, args)?
            .map(|row| Ok(row.get::<i64>(1)?.expect("an id is NOT NULL")))
            .collect()
    })
}
