//! `ledger_staging_drain` — the staging-table committer (SPIKE-A shape,
//! design-v3.2 §3).
//!
//! Claims up to `limit` pending `ledger_inbox` rows with `FOR UPDATE SKIP
//! LOCKED ORDER BY id`, applies each through the SAME per-method dispatch as
//! `ledger_submit_trx` (`submit::apply_submission`), and marks each row's
//! outcome. The caller (a committer connection or worker) loops this call; K
//! such loops coalesce K batches into K commits — the fsync amortization that
//! is the staging path's structural win.
//!
//! Failure isolation: each submission applies inside a subtransaction
//! (`PgTryBuilder`). A failing submission — an unknown pool, a bad payload — rolls
//! back only its own writes and marks its row 'failed' with the error text; the rest
//! of the batch proceeds. A second copy of an entry that the ledger already has is
//! 'done', and it writes nothing. If its content is different, it fails.
//! An entry for a specific unit that is not ready (the unit has no receipt yet, or
//! it is still in stock) waits: its row stays pending, with the reason in `error`,
//! and a later call claims it after `retry_at`.
//! Transient errors (deadlock, lock timeout, cancel, exhausted resources) are
//! raised instead, so the batch rolls back and its rows stay pending.
//! The status updates commit atomically with the batch's ledger writes, so a
//! mid-drain crash commits nothing and the rows are re-claimed cleanly (WAL is
//! the recovery protocol).
//!
//! Cross-committer same-pool apply order is not guaranteed (per-committer FIFO
//! only), and no method needs it. FIFO, LIFO and WAC get their final cost from
//! recalc's R-1 re-sort on (pool_id, posted_at, id). The cost of a STD line
//! depends only on its date. The quantity delta is commutative, and a pool can go
//! negative. A specific unit waits, as above.
//!
//! Backpressure (recalc-c §5) gates ADMISSION only: the `ledger_inbox` BEFORE
//! INSERT trigger rejects enqueues to throttled pools; this drain applies
//! already-admitted envelopes unchecked — accepted work is never
//! retroactively failed.

use chrono::{DateTime, Utc};
use pgrx::pg_sys::panic::{CaughtError, ErrorReportWithLevel};
use pgrx::prelude::*;

use crate::submit::{apply_submission, bail, LineJson};

/// Saved state for an internal subtransaction (the plpgsql exception-block
/// pattern): `PgTryBuilder` alone only catches the unwind and flushes the
/// error state — it does NOT undo the failed submission's writes. The
/// subtransaction is what makes the rollback real; the saved memory context
/// and resource owner are restored on both exit paths.
pub(crate) struct SubTx {
    memcx: pgrx::pg_sys::MemoryContext,
    owner: pgrx::pg_sys::ResourceOwner,
}

pub(crate) fn subtx_begin() -> SubTx {
    unsafe {
        let saved = SubTx {
            memcx: pgrx::pg_sys::CurrentMemoryContext,
            owner: pgrx::pg_sys::CurrentResourceOwner,
        };
        pgrx::pg_sys::BeginInternalSubTransaction(std::ptr::null());
        pgrx::pg_sys::MemoryContextSwitchTo(saved.memcx);
        saved
    }
}

pub(crate) fn subtx_release(saved: SubTx) {
    unsafe {
        pgrx::pg_sys::ReleaseCurrentSubTransaction();
        pgrx::pg_sys::MemoryContextSwitchTo(saved.memcx);
        pgrx::pg_sys::CurrentResourceOwner = saved.owner;
    }
}

pub(crate) fn subtx_rollback(saved: SubTx) {
    unsafe {
        pgrx::pg_sys::RollbackAndReleaseCurrentSubTransaction();
        pgrx::pg_sys::MemoryContextSwitchTo(saved.memcx);
        pgrx::pg_sys::CurrentResourceOwner = saved.owner;
    }
}

/// Errors that say nothing about the submission itself. They abort the whole
/// drain, which leaves every claimed row pending for the next call; a 'failed'
/// mark is final and would lose a valid envelope.
pub(crate) fn is_transient(code: PgSqlErrorCode) -> bool {
    use PgSqlErrorCode::*;
    matches!(
        code,
        ERRCODE_T_R_SERIALIZATION_FAILURE
            | ERRCODE_T_R_DEADLOCK_DETECTED
            | ERRCODE_LOCK_NOT_AVAILABLE
            | ERRCODE_QUERY_CANCELED
            | ERRCODE_INSUFFICIENT_RESOURCES
            | ERRCODE_DISK_FULL
            | ERRCODE_OUT_OF_MEMORY
    )
}

/// The error report of a caught error.
pub(crate) fn report_of(cause: &CaughtError) -> &ErrorReportWithLevel {
    match cause {
        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => report,
        CaughtError::RustPanic { ereport, .. } => ereport,
    }
}

/// One claimed inbox row, decoded and ready to apply.
struct Claimed {
    id: i64,
    trx_type: String,
    source_id: i64,
    posted_at: DateTime<Utc>,
    lines: Vec<LineJson>,
}

/// Claim up to `p_limit` pending rows (SKIP LOCKED, id order), apply each in a
/// subtransaction, mark the outcome, and return the number of rows claimed
/// (the committer loop's progress signal; 0 = nothing to do now).
#[pg_extern]
fn ledger_staging_drain(p_limit: i32) -> i64 {
    let limit = i64::from(p_limit.max(1));
    apply_claimed(
        "(retry_at IS NULL OR retry_at <= clock_timestamp()) \
         ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $1",
        limit.into(),
    )
    .0
}

/// Post every pending entry with a date up to the end of the period, for the close.
/// Returns the number of posted entries.
///
/// It waits for the entries that a worker has in hand, and it does not wait for
/// `retry_at`. A posted entry can make a waiting one possible, so it goes round
/// again until a round posts nothing. The period is pending close, so no entry
/// joins them.
pub(crate) fn post_entries_through(period_end: &str) -> i64 {
    let mut posted = 0;
    loop {
        let (_, done) = apply_claimed(
            "posted_at < (($1::date + 1)::timestamp AT TIME ZONE 'UTC') ORDER BY id FOR UPDATE",
            period_end.to_string().into(),
        );
        if done == 0 {
            return posted;
        }
        posted += done;
    }
}

/// Claim the pending rows that `which` selects, apply each in a subtransaction, and
/// mark the outcome. Returns the number of claimed rows and of posted ones.
fn apply_claimed(which: &str, arg: pgrx::datum::DatumWithOid<'_>) -> (i64, i64) {
    // 1. Claim. posted_at travels as epoch microseconds (dependency-free
    //    round-trip; the apply re-renders RFC3339 for the CTE casts).
    let raw: Vec<(i64, String, i64, i64, serde_json::Value)> =
        Spi::connect_mut(|client| -> Result<_, pgrx::spi::Error> {
            let mut table = client.update(
                format!(
                    "SELECT id, trx_type::text, source_id, \
                            (extract(epoch FROM posted_at) * 1000000)::bigint, lines \
                       FROM ledger_inbox WHERE status = 'pending' AND {which}"
                )
                .as_str(),
                None,
                &[arg],
            )?;
            let mut out = Vec::new();
            while let Some(row) = table.next() {
                out.push((
                    row.get::<i64>(1)?.expect("ledger_inbox.id NOT NULL"),
                    row.get::<String>(2)?.expect("ledger_inbox.trx_type NOT NULL"),
                    row.get::<i64>(3)?.expect("ledger_inbox.source_id NOT NULL"),
                    row.get::<i64>(4)?.expect("ledger_inbox.posted_at NOT NULL"),
                    row.get::<pgrx::JsonB>(5)?.expect("ledger_inbox.lines NOT NULL").0,
                ));
            }
            Ok(out)
        })
        .unwrap_or_else(|e| {
            bail(
                PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
                format!("ledger_staging_drain: claim failed: {e}"),
            )
        });

    if raw.is_empty() {
        return (0, 0);
    }
    let claimed_count = raw.len() as i64;

    // 2. Decode. A row whose payload does not decode is a 'failed' outcome,
    //    not a batch abort.
    let mut done_ids: Vec<i64> = Vec::with_capacity(raw.len());
    let mut failed_ids: Vec<i64> = Vec::new();
    let mut failed_errors: Vec<String> = Vec::new();
    let mut waiting_ids: Vec<i64> = Vec::new();
    let mut waiting_errors: Vec<String> = Vec::new();
    let mut ready: Vec<Claimed> = Vec::with_capacity(raw.len());

    for (id, trx_type, source_id, posted_at_us, lines_json) in raw {
        let posted_at = match DateTime::<Utc>::from_timestamp_micros(posted_at_us) {
            Some(t) => t,
            None => {
                failed_ids.push(id);
                failed_errors.push(format!("posted_at out of range: {posted_at_us}us"));
                continue;
            }
        };
        match serde_json::from_value::<Vec<LineJson>>(lines_json) {
            Ok(lines) => ready.push(Claimed { id, trx_type, source_id, posted_at, lines }),
            Err(e) => {
                failed_ids.push(id);
                failed_errors.push(format!("lines decode failed: {e}"));
            }
        }
    }

    // 3. Apply each submission in its own subtransaction: an error rolls back
    //    only that submission's writes and records the message. PgTryBuilder
    //    flushes the caught error state; the explicit subtransaction is what
    //    undoes the writes.
    for c in ready {
        let sub = subtx_begin();
        let outcome: Result<i64, CaughtError> = PgTryBuilder::new(|| {
            Ok(apply_submission(&c.trx_type, c.source_id, c.posted_at, &c.lines, false))
        })
        .catch_others(Err)
        .execute();

        match outcome {
            Ok(_trx_id) => {
                subtx_release(sub);
                done_ids.push(c.id);
            }
            Err(cause) => {
                // Before any re-raise: a caller's own exception block rolls
                // back exactly one level, which must be its own.
                subtx_rollback(sub);
                let report = report_of(&cause);
                if is_transient(report.sql_error_code()) {
                    cause.rethrow();
                }
                let (ids, errors) = if report.sql_error_code()
                    == PgSqlErrorCode::ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION
                {
                    (&mut waiting_ids, &mut waiting_errors)
                } else {
                    (&mut failed_ids, &mut failed_errors)
                };
                ids.push(c.id);
                errors.push(report.message().to_string());
            }
        }
    }

    let done_count = done_ids.len() as i64;

    // 4. Record outcomes (same tx as the ledger writes).
    Spi::connect_mut(|client| -> Result<(), pgrx::spi::Error> {
        if !done_ids.is_empty() {
            client.update(
                "UPDATE ledger_inbox \
                    SET status = 'done', error = NULL, retry_at = NULL, \
                        drained_at = clock_timestamp() \
                  WHERE id = ANY($1::bigint[])",
                None,
                &[done_ids.into()],
            )?;
        }
        if !failed_ids.is_empty() {
            client.update(
                "UPDATE ledger_inbox \
                    SET status = 'failed', error = f.msg, retry_at = NULL, drained_at = clock_timestamp() \
                   FROM UNNEST($1::bigint[], $2::text[]) AS f(fid, msg) \
                  WHERE ledger_inbox.id = f.fid",
                None,
                &[failed_ids.into(), failed_errors.into()],
            )?;
        }
        if !waiting_ids.is_empty() {
            // The pause is the age of the row, so it doubles with each attempt,
            // from one second up to one minute.
            client.update(
                "UPDATE ledger_inbox \
                    SET error = f.msg, \
                        retry_at = clock_timestamp() \
                                   + LEAST(GREATEST(clock_timestamp() - enqueued_at, '1 second'), '1 minute') \
                   FROM UNNEST($1::bigint[], $2::text[]) AS f(fid, msg) \
                  WHERE ledger_inbox.id = f.fid",
                None,
                &[waiting_ids.into(), waiting_errors.into()],
            )?;
        }
        Ok(())
    })
    .unwrap_or_else(|e| {
        bail(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            format!("ledger_staging_drain: outcome update failed: {e}"),
        )
    });

    (claimed_count, done_count)
}
