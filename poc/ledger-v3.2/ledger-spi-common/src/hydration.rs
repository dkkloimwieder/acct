//! Snapshot hydration for the ledger-core dispatch paths (STD / specific).
//!
//! Reads, for the touched pool set, everything ledger-core needs:
//!   1. pool routing — `method`, `(sku_id, location_id)`.
//!   2. aggregate row (`layer_id = 0`) for every pool — one row per pool.
//!   3. materialized layer rows (`layer_id > 0`) ONLY for specific pools (K=1
//!      each). Skipped entirely when no specific pool is touched.
//!   4. standard_cost — the one on the date of the submission and the later
//!      ones, by `(sku_id, location_id)`, only when the touched set contains an
//!      STD pool. An STD pool with no matching standard_cost row
//!      simply has no entry in `standard_cost_of`; ledger-core raises
//!      `MissingStandardCost` when (and only when) it tries to use it.
//!   5. posting accounts — every touched pool (§3.7), same join shape as
//!      standard_cost. A pool with no posting_account_map row gets no entry;
//!      ledger-core raises `MissingPostingAccounts` when it processes the line.
//!
//! Caller must already hold the pool-row locks (`pool_row_lock::lock_pool_rows`)
//! on every pool_id — otherwise reads can race a concurrent writer and produce a
//! stale snapshot.

use chrono::{DateTime, Utc};
use ledger_core::{PoolMethod, PoolStateRow, PostingAccounts, Snapshot, StandardCost};
use pgrx::prelude::*;

/// Hydrate a [`Snapshot`] for the given pool_ids and the date of the submission.
///
/// A pool_id present in `lines` but absent from `pool` lands with no entry in
/// `method_of`; ledger-core then surfaces it as `LedgerError::UnknownPool`.
pub fn hydrate_snapshot(
    pool_ids: &[i64],
    posted_at: DateTime<Utc>,
) -> Result<Snapshot, pgrx::spi::Error> {
    if pool_ids.is_empty() {
        return Ok(Snapshot::default());
    }

    let mut ids: Vec<i64> = pool_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();

    let mut snapshot = Snapshot::default();

    // ── 1. pool routing info ───────────────────────────────────────
    Spi::connect(|client| -> Result<(), pgrx::spi::Error> {
        let mut t = client.select(
            "SELECT id, method::text, sku_id, location_id \
               FROM pool \
              WHERE id = ANY($1::bigint[])",
            None,
            &[ids.clone().into()],
        )?;
        while let Some(row) = t.next() {
            let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
            let m: String = row.get::<String>(2)?.unwrap_or_default();
            let sku_id: i64 = row.get::<i64>(3)?.unwrap_or(0);
            let location_id: i64 = row.get::<i64>(4)?.unwrap_or(0);

            let method = match m.as_str() {
                "fifo" => PoolMethod::Fifo,
                "lifo" => PoolMethod::Lifo,
                "wac" => PoolMethod::Wac,
                "std" => PoolMethod::Std,
                "specific" => PoolMethod::Specific,
                _ => continue, // unknown enum value — surfaces as UnknownPool downstream
            };
            snapshot.method_of.insert(pid, method);
            snapshot.sku_location_of.insert(pid, (sku_id, location_id));
        }
        Ok(())
    })?;

    // ── 2. aggregate row (layer_id = 0) for every pool ─────────────
    Spi::connect(|client| -> Result<(), pgrx::spi::Error> {
        let mut t = client.select(
            "SELECT pool_id, qty, unit_cost, value_sum \
               FROM pool_state \
              WHERE pool_id = ANY($1::bigint[]) AND layer_id = 0",
            None,
            &[ids.clone().into()],
        )?;
        while let Some(row) = t.next() {
            let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
            let qty: i64 = row.get::<i64>(2)?.unwrap_or(0);
            let unit_cost: i64 = row.get::<i64>(3)?.unwrap_or(0);
            let value_sum: i64 = row.get::<i64>(4)?.unwrap_or(0);
            snapshot
                .pools
                .entry(pid)
                .or_default()
                .push(PoolStateRow { layer_id: 0, qty, unit_cost, value_sum });
        }
        Ok(())
    })?;

    // ── 3. specific layer rows (layer_id > 0), specific pools only ──
    let specific: Vec<i64> = ids
        .iter()
        .copied()
        .filter(|pid| snapshot.method_of.get(pid).copied() == Some(PoolMethod::Specific))
        .collect();

    if !specific.is_empty() {
        Spi::connect(|client| -> Result<(), pgrx::spi::Error> {
            let mut t = client.select(
                "SELECT pool_id, layer_id, qty, unit_cost, value_sum \
                   FROM pool_state \
                  WHERE pool_id = ANY($1::bigint[]) AND layer_id > 0 \
                  ORDER BY pool_id, layer_id",
                None,
                &[specific.into()],
            )?;
            while let Some(row) = t.next() {
                let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
                let layer_id: i64 = row.get::<i64>(2)?.unwrap_or(0);
                let qty: i64 = row.get::<i64>(3)?.unwrap_or(0);
                let unit_cost: i64 = row.get::<i64>(4)?.unwrap_or(0);
                let value_sum: i64 = row.get::<i64>(5)?.unwrap_or(0);
                snapshot
                    .pools
                    .entry(pid)
                    .or_default()
                    .push(PoolStateRow { layer_id, qty, unit_cost, value_sum });
            }
            Ok(())
        })?;
    }

    // ── 4. standard_cost (STD pools only) ───────────────────────────
    let needs_standard: Vec<i64> = ids
        .iter()
        .copied()
        .filter(|pid| snapshot.method_of.get(pid).copied() == Some(PoolMethod::Std))
        .collect();

    if !needs_standard.is_empty() {
        Spi::connect(|client| -> Result<(), pgrx::spi::Error> {
            let mut t = client.select(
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
                &[needs_standard.into(), posted_at.to_rfc3339().into()],
            )?;
            while let Some(row) = t.next() {
                let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
                let Some(unit_cost) = row.get::<i64>(2)? else { continue };
                match row.get::<i64>(3)? {
                    None => {
                        snapshot.standard_cost_of.insert(pid, unit_cost);
                    }
                    Some(micros) => {
                        let start_at = DateTime::from_timestamp_micros(micros)
                            .expect("the start of a standard cost is a finite date");
                        snapshot
                            .later_standards_of
                            .entry(pid)
                            .or_default()
                            .push(StandardCost { start_at, unit_cost });
                    }
                }
            }
            Ok(())
        })?;
    }

    // ── 5. posting accounts — every touched pool (§3.7) ────────────
    Spi::connect(|client| -> Result<(), pgrx::spi::Error> {
        let mut t = client.select(
            "SELECT p.id, \
                    m.receipt_debit, m.receipt_credit, \
                    m.transfer_debit, m.transfer_credit, \
                    m.build_debit, m.build_credit, \
                    m.scrap_debit, m.scrap_credit, \
                    m.adjustment_debit, m.adjustment_credit, \
                    m.revaluation_debit, m.revaluation_credit, \
                    m.variance_acct \
               FROM pool p \
               JOIN posting_account_map m \
                 ON m.sku_id = p.sku_id AND m.location_id = p.location_id \
              WHERE p.id = ANY($1::bigint[])",
            None,
            &[ids.clone().into()],
        )?;
        while let Some(row) = t.next() {
            let pid: i64 = row.get::<i64>(1)?.unwrap_or(0);
            let g = |c: usize| -> i64 { row.get::<i64>(c).ok().flatten().unwrap_or(0) };
            snapshot.posting_accounts_of.insert(
                pid,
                PostingAccounts {
                    receipt: (g(2), g(3)),
                    transfer: (g(4), g(5)),
                    build: (g(6), g(7)),
                    scrap: (g(8), g(9)),
                    adjustment: (g(10), g(11)),
                    revaluation: (g(12), g(13)),
                    variance: row.get::<i64>(14)?,
                },
            );
        }
        Ok(())
    })?;

    Ok(snapshot)
}
