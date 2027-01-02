//! `ledger_reopen_period` — open the latest closed period again (design-v3.2
//! §7.5).
//!
//! A period reopens in two cases: a late discovery changes the cost of a closed
//! period, so its pool halts (§7.3), or a document of that period is missing. The
//! function opens the period and restarts the pools that halted against it. It
//! changes no cost. The workers, or the next close, recalculate the pools, and
//! each correction keeps the date of its issue. The operator then closes the
//! period again, with all gates.
//!
//! The order rule (the latest closed period first) and the need for a record are
//! in the transition guard of 0042.

use pgrx::prelude::*;
use serde_json::json;

use crate::close::{load_period, lock_closes};
use crate::recalc::{escalated_pools, lock_all_items};
use crate::submit::{bail, require_read_committed};

/// Returns a report. A period that is not closed stays as it is.
///
/// `actor` and `reason` are optional only in the signature: Postgres skips a
/// function call with a NULL for a required argument and returns NULL, and the
/// record table rejects the NULL with an error.
#[pg_extern]
fn ledger_reopen_period(
    period_id: i64,
    actor: Option<&str>,
    reason: Option<&str>,
) -> pgrx::JsonB {
    require_read_committed("ledger_reopen_period");
    lock_closes();
    let period = load_period(period_id);
    if period.state != "closed" {
        return pgrx::JsonB(json!({
            "period_id": period_id,
            "reopened": false,
            "state": period.state,
        }));
    }
    // A pass that started before this point still sees the closed period, and it
    // can halt its pool. Wait for it, so that the update below finds the halt.
    lock_all_items();

    let resumed = Spi::connect_mut(|client| -> Result<Vec<i64>, pgrx::spi::Error> {
        client.update(
            "INSERT INTO accounting_period_reopening \
                    (period_id, reopened_by, reason, closed_at, closed_by) \
             SELECT id, $2, $3, closed_at, closed_by FROM accounting_period WHERE id = $1",
            None,
            &[period_id.into(), actor.into(), reason.into()],
        )?;
        client.update(
            "UPDATE accounting_period SET state = 'open', closed_at = NULL, closed_by = NULL \
              WHERE id = $1",
            None,
            &[period_id.into()],
        )?;
        // A saved stock holds only for the periods that are still closed.
        client.update(
            "DELETE FROM pool_closed_state \
              WHERE closed_before > COALESCE( \
                        (SELECT max(end_date) + 1 FROM accounting_period \
                          WHERE state = 'closed')::timestamp AT TIME ZONE 'UTC', \
                        '-infinity')",
            None,
            &[],
        )?;
        // A pool whose divergence is in an earlier closed period stays halted. Its
        // queue row and its recost floor are still there, so a worker claims a
        // resumed pool and replays it from the start.
        let resumed = client.update(
            "WITH resumed AS ( \
                 UPDATE recalc_escalation e SET resolved_at = now() \
                   FROM trx_line t \
                  WHERE e.resolved_at IS NULL AND t.id = e.depletion_trx_line_id \
                    AND t.posted_at >= COALESCE( \
                            (SELECT max(end_date) + 1 FROM accounting_period \
                              WHERE state = 'closed')::timestamp AT TIME ZONE 'UTC', \
                            '-infinity') \
                 RETURNING e.pool_id) \
             SELECT pool_id FROM resumed ORDER BY pool_id",
            None,
            &[],
        )?;
        resumed.map(|row| Ok(row.get::<i64>(1)?.expect("pool_id NOT NULL"))).collect()
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_reopen_period: reopen of period {period_id} failed: {e}"),
        )
    });

    let halted: Vec<_> = escalated_pools()
        .into_iter()
        .map(|(pool_id, closed_period_id)| {
            json!({"pool_id": pool_id, "closed_period_id": closed_period_id})
        })
        .collect();
    pgrx::JsonB(json!({
        "period_id": period_id,
        "reopened": true,
        "state": "open",
        "reopened_by": actor,
        "reason": reason,
        "was_closed_at": period.closed_at,
        "was_closed_by": period.closed_by,
        "resumed_pools": resumed,
        "halted": halted,
    }))
}
