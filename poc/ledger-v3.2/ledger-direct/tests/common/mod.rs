//! Shared test helpers for ledger-direct acceptance + property binaries.
//!
//! Each binary is a separate `tokio` integration test against the `poc_v3_2`
//! database with the `ledger_direct` extension installed. Tests run with
//! `--test-threads=1` because they TRUNCATE shared tables; the extension is
//! shmem-free, so synchronous tx commit is a sufficient barrier.
//!
//! Reference rows (sku/location/account/pool) use application-assigned BIGINT
//! ids per design-v3.1 §2.2/§2.4 — the helpers below supply explicit ids so
//! tests can assert against them directly.

#![allow(dead_code)]

use ledger_core::banker_div;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Duration;

pub const POC_DSN: &str = "postgres://acct:acct_dev@localhost:5111/poc_v3_2";

/// Fixed RFC3339 posted_at used across fixtures.
pub const TS: &str = "2026-07-11T12:00:00+00:00";

/// Chart-of-accounts ids every fixture seeds.
pub const INV_ACCT: i64 = 100;
pub const AP_ACCT: i64 = 200;
pub const VAR_ACCT: i64 = 300;
pub const ADJ_ACCT: i64 = 400;

pub async fn connect_pool() -> PgPool {
    PgPoolOptions::new()
        .max_connections(32)
        .acquire_timeout(Duration::from_secs(10))
        .connect(POC_DSN)
        .await
        .expect("connect to poc_v3_2")
}

/// TRUNCATE all ledger + reference + staging + recalc tables RESTART IDENTITY,
/// and reset the backpressure config to its migration defaults (tests lower
/// the bounds to build cheap fixtures).
pub async fn reset_state(pool: &PgPool) {
    sqlx::query(
        "TRUNCATE TABLE feed_reseed_pending, posting_line_dimension, posting_line, \
                       cost_settlement, cost_layer_consumption, pool_settlement, \
                       recalc_queue, recalc_backlog, recalc_backpressure, \
                       ledger_inbox, trx_line, trx, \
                       pool_state, pool, standard_cost, average_cost_range, posting_account_map, \
                       sku, location, account, accounting_period \
                       RESTART IDENTITY CASCADE",
    )
    .execute(pool)
    .await
    .expect("reset_state TRUNCATE");
    sqlx::query("UPDATE recalc_backpressure_config SET bound_events = DEFAULT, low_water = DEFAULT")
        .execute(pool)
        .await
        .expect("reset backpressure config");
    sqlx::query("UPDATE close_gate_config SET feed_required = DEFAULT")
        .execute(pool)
        .await
        .expect("reset close gate config");
    set_late_entry_wait(pool, "0").await;
}

/// How long a pool waits after a late entry. `reset_state` sets 0, so a test that
/// does not ask for a wait sees the result of each pass at once.
pub async fn set_late_entry_wait(pool: &PgPool, wait: &str) {
    sqlx::query("UPDATE recalc_config SET late_entry_wait = $1::interval")
        .bind(wait)
        .execute(pool)
        .await
        .expect("set recalc_config.late_entry_wait");
}

/// Set the close gate's feed-currency policy (0020). Every binary starts
/// strict (`reset_state` restores the TRUE default); a test that closes
/// without ever creating a feed slot must waive it explicitly, which is what
/// makes the waiver visible and auditable per-test.
pub async fn set_feed_required(pool: &PgPool, required: bool) {
    sqlx::query("UPDATE close_gate_config SET feed_required = $1")
        .bind(required)
        .execute(pool)
        .await
        .expect("set close_gate_config.feed_required");
}

/// A seeded single-pool fixture with deterministic ids.
pub struct Fixture {
    pub sku_id: i64,
    pub loc_id: i64,
    pub pool_id: i64,
}

/// Seed one pool of the given method + provisional basis (basis is only
/// meaningful for FIFO/LIFO).
pub async fn seed_fixture(pool: &PgPool, method: &str, basis: &str) -> Fixture {
    seed_pool(pool, 1, 1, 1, method, basis).await
}

/// Seed a pool with explicit ids (lets a test create several pools). Inserts
/// the sku, location, the shared chart accounts, and the posting_account_map
/// row idempotently so multiple pools in one test compose.
pub async fn seed_pool(
    pool: &PgPool,
    pool_id: i64,
    sku_id: i64,
    loc_id: i64,
    method: &str,
    basis: &str,
) -> Fixture {
    sqlx::query("INSERT INTO sku (id, code, name, stock_unit) VALUES ($1, $2, $3, 'each') ON CONFLICT DO NOTHING")
        .bind(sku_id)
        .bind(format!("SKU-{sku_id}"))
        .bind(format!("Test SKU {sku_id}"))
        .execute(pool)
        .await
        .expect("insert sku");
    sqlx::query("INSERT INTO location (id, code, name) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING")
        .bind(loc_id)
        .bind(format!("LOC-{loc_id}"))
        .bind(format!("Test location {loc_id}"))
        .execute(pool)
        .await
        .expect("insert location");
    for (id, code, ty) in [
        (INV_ACCT, "INV", "asset"),
        (AP_ACCT, "AP", "liability"),
        (VAR_ACCT, "VARIANCE", "expense"),
        (ADJ_ACCT, "ADJ", "expense"),
    ] {
        sqlx::query(
            "INSERT INTO account (id, code, name, type) VALUES ($1, $2, $2, $3::account_type) \
             ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(code)
        .bind(ty)
        .execute(pool)
        .await
        .expect("insert account");
    }
    sqlx::query(
        "INSERT INTO posting_account_map \
           (sku_id, location_id, receipt_debit, receipt_credit, transfer_debit, transfer_credit, \
            build_debit, build_credit, scrap_debit, scrap_credit, adjustment_debit, \
            adjustment_credit, revaluation_debit, revaluation_credit, variance_acct) \
         VALUES ($1, $2, $3, $4, $3, $5, $3, $5, $3, $5, $3, $5, $3, $5, $6) \
         ON CONFLICT DO NOTHING",
    )
    .bind(sku_id)
    .bind(loc_id)
    .bind(INV_ACCT)
    .bind(AP_ACCT)
    .bind(ADJ_ACCT)
    .bind(VAR_ACCT)
    .execute(pool)
    .await
    .expect("insert posting_account_map");
    sqlx::query(
        "INSERT INTO pool (id, sku_id, location_id, identity_key, method, provisional_basis) \
         VALUES ($1, $2, $3, CASE WHEN $4 = 'specific' THEN $1 ELSE 0 END, $4::pool_method, \
                 $5::pool_provisional_basis) \
         ON CONFLICT DO NOTHING",
    )
    .bind(pool_id)
    .bind(sku_id)
    .bind(loc_id)
    .bind(method)
    .bind(basis)
    .execute(pool)
    .await
    .expect("insert pool");

    Fixture { sku_id, loc_id, pool_id }
}

/// Insert the first standard cost of a fixture's (sku, location).
pub async fn set_standard_cost(pool: &PgPool, f: &Fixture, unit_cost: i64) {
    sqlx::query("INSERT INTO standard_cost (sku_id, location_id, unit_cost) VALUES ($1, $2, $3)")
        .bind(f.sku_id)
        .bind(f.loc_id)
        .bind(unit_cost)
        .execute(pool)
        .await
        .expect("insert standard_cost");
}

/// Call ledger_change_standard_cost. Returns the id of the standard cost row.
pub async fn change_standard_cost(
    pool: &PgPool,
    sku_id: i64,
    location_id: i64,
    unit_cost: i64,
    start_at: &str,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_change_standard_cost($1, $2, $3, $4)")
        .bind(sku_id)
        .bind(location_id)
        .bind(unit_cost)
        .bind(start_at)
        .fetch_one(pool)
        .await
}

/// One-line JSONB payload builder. A receipt sends `qty * unit_cost` as its value.
pub fn line(pool_id: i64, line_type: &str, qty: i64, unit_cost: i64) -> Value {
    value_line(pool_id, line_type, qty, qty * unit_cost)
}

/// The same with the total value of a receipt. An issue sends none.
pub fn value_line(pool_id: i64, line_type: &str, qty: i64, value: i64) -> Value {
    let value = (qty > 0).then_some(value);
    json!({"pool_id": pool_id, "line_type": line_type, "source_id": 1, "qty": qty, "value": value})
}

/// Call ledger_submit_trx; Ok(trx_id) or the raw sqlx error.
pub async fn submit(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    lines: Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar::<_, i64>("SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)")
        .bind(trx_type)
        .bind(source_id)
        .bind(TS)
        .bind(lines)
        .fetch_one(pool)
        .await
}

/// SQLSTATE of an sqlx error (empty string when not a database error).
pub fn sqlstate(err: &sqlx::Error) -> String {
    match err {
        sqlx::Error::Database(db) => db.code().map(|c| c.to_string()).unwrap_or_default(),
        _ => String::new(),
    }
}

/// Enqueue one submission into ledger_inbox; returns the inbox row id.
pub async fn enqueue(pool: &PgPool, trx_type: &str, source_id: i64, lines: Value) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "INSERT INTO ledger_inbox (trx_type, source_id, posted_at, lines) \
         VALUES ($1::trx_type, $2, $3::timestamptz, $4::jsonb) RETURNING id",
    )
    .bind(trx_type)
    .bind(source_id)
    .bind(TS)
    .bind(lines)
    .fetch_one(pool)
    .await
    .expect("enqueue into ledger_inbox")
}

/// Run one ledger_staging_drain(limit); returns the claimed count.
pub async fn drain(pool: &PgPool, limit: i32) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT ledger_staging_drain($1)")
        .bind(limit)
        .fetch_one(pool)
        .await
        .expect("ledger_staging_drain")
}

/// Wait until a statement that contains `text` waits for a lock.
pub async fn wait_until_blocked(pool: &PgPool, text: &str) {
    for _ in 0..400 {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
              WHERE datname = current_database() AND wait_event_type = 'Lock' \
                AND pid <> pg_backend_pid() AND position($1 IN query) > 0)",
        )
        .bind(text)
        .fetch_one(pool)
        .await
        .unwrap();
        if blocked {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{text} never waited for a lock");
}

/// Every row that an entry can write, as text. Two equal results mean that nothing
/// was written in between.
pub async fn ledger_rows(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT r FROM (SELECT 'trx ' || t AS r FROM trx t \
                        UNION ALL SELECT 'trx_line ' || t FROM trx_line t \
                        UNION ALL SELECT 'posting_line ' || t FROM posting_line t \
                        UNION ALL SELECT 'pool_state ' || t FROM pool_state t) rows ORDER BY r",
    )
    .fetch_all(pool)
    .await
    .expect("ledger rows")
}

/// The aggregate row (qty, unit_cost, value_sum) for a pool; None when absent.
pub async fn aggregate(pool: &PgPool, pool_id: i64) -> Option<(i64, i64, i64)> {
    sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT qty, unit_cost, value_sum FROM pool_state WHERE pool_id = $1 AND layer_id = 0",
    )
    .bind(pool_id)
    .fetch_optional(pool)
    .await
    .expect("read aggregate")
}

pub async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.to_owned())).fetch_one(pool).await.expect("count query")
}

/// Balance of the inventory account over all journal rows.
pub async fn inventory_balance(pool: &PgPool) -> i64 {
    count(
        pool,
        &format!(
            "SELECT COALESCE(sum(CASE WHEN debit_account = {INV_ACCT} THEN amount ELSE 0 END \
                               - CASE WHEN credit_account = {INV_ACCT} THEN amount ELSE 0 END), 0)::bigint \
               FROM posting_line"
        ),
    )
    .await
}

/// Net amount of one pool on the inventory account.
pub async fn pool_journal(pool: &PgPool, pool_id: i64) -> i64 {
    sqlx::query_scalar(
        "SELECT COALESCE(sum(CASE WHEN p.debit_account = $2 THEN p.amount ELSE -p.amount END), 0)::bigint \
           FROM posting_line p JOIN trx_line l ON l.id = p.trx_line_id \
          WHERE l.pool_id = $1 AND $2 IN (p.debit_account, p.credit_account)",
    )
    .bind(pool_id)
    .bind(INV_ACCT)
    .fetch_one(pool)
    .await
    .expect("pool journal")
}

/// Cost corrections whose journal row does not carry the date of the corrected
/// issue, or whose line does not carry the time of the run. The fixtures never
/// date an issue within a day of the run.
pub async fn misdated_corrections(pool: &PgPool) -> i64 {
    count(
        pool,
        "SELECT count(*) FROM posting_line pl \
           JOIN trx_line tl ON tl.id = pl.trx_line_id \
           JOIN trx_line issue ON issue.id = tl.source_trx_line_id \
          WHERE pl.event_type = 'cost_adjustment' \
            AND (pl.posted_at <> issue.posted_at \
                 OR abs(extract(epoch FROM tl.posted_at - pl.created_at)) > 60)",
    )
    .await
}

// ── Recalc-engine helpers (feed loop + ledger_recalc_step) ──────────────────

pub const SLOT: &str = "ledger_feed";
pub const PUBLICATION: &str = "ledger_feed";

/// Timestamp grid for business-date scenarios (RFC3339, one per hour).
pub const T09: &str = "2026-07-11T09:00:00+00:00";
pub const T10: &str = "2026-07-11T10:00:00+00:00";
pub const T11: &str = "2026-07-11T11:00:00+00:00";
pub const T12: &str = "2026-07-11T12:00:00+00:00";
pub const T13: &str = "2026-07-11T13:00:00+00:00";
pub const T14: &str = "2026-07-11T14:00:00+00:00";

/// Fresh feed cursor: drop the slot if present, recreate it, return the
/// consumer. Call BEFORE submitting the events a test wants delivered.
pub async fn reset_feed(pool: &PgPool) -> ledger_feed::FeedConsumer {
    drop_feed_slot(pool).await;
    let consumer = ledger_feed::FeedConsumer::new(pool.clone(), SLOT, PUBLICATION);
    assert!(consumer.ensure_slot().await.expect("create feed slot"));
    consumer
}

/// Best-effort slot cleanup so a finished binary doesn't leave a lagging slot
/// pinning cluster WAL between test runs.
pub async fn drop_feed_slot(pool: &PgPool) {
    sqlx::query(
        "SELECT pg_drop_replication_slot(slot_name) \
         FROM pg_replication_slots WHERE slot_name = $1",
    )
    .bind(SLOT)
    .execute(pool)
    .await
    .expect("drop feed slot");
}

/// Ingest everything currently in the slot (loop until an empty tick).
pub async fn ingest_all(consumer: &ledger_feed::FeedConsumer) {
    loop {
        let report = consumer.ingest_once(10_000).await.expect("feed ingest");
        if report.messages == 0 {
            break;
        }
    }
}

/// Ingest until the slot is CURRENT, not merely until the queue drained.
///
/// `ingest_all` stops at the first empty tick, but that tick's cursor target
/// is the anchor captured before its peek — any WAL written since (including
/// the previous tick's own apply) leaves the slot marginally behind. The close
/// gate's feed-currency leg (0020) compares against `pg_current_wal_lsn()`, so
/// a test that must close cleanly has to reach the write pointer, not just an
/// empty queue. Loops to a fixed point.
pub async fn ingest_until_current(pool: &PgPool, consumer: &ledger_feed::FeedConsumer) {
    for _ in 0..64 {
        ingest_all(consumer).await;
        let current = sqlx::query_scalar::<_, bool>(
            "SELECT COALESCE(bool_or(confirmed_flush_lsn >= pg_current_wal_lsn()), false) \
               FROM pg_replication_slots \
              WHERE slot_name = $1 AND database = current_database()",
        )
        .bind(SLOT)
        .fetch_one(pool)
        .await
        .expect("read slot currency");
        if current {
            return;
        }
    }
    panic!("feed slot never reached the WAL write pointer");
}

/// Call ledger_submit_trx with an explicit posted_at; returns the trx id.
pub async fn submit_at(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    posted_at: &str,
    lines: Value,
) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)")
        .bind(trx_type)
        .bind(source_id)
        .bind(posted_at)
        .bind(lines)
        .fetch_one(pool)
        .await
        .expect("ledger_submit_trx")
}

/// Submit a single-line po_receipt at `posted_at`; returns the trx_line id.
pub async fn receipt_at(
    pool: &PgPool,
    pool_id: i64,
    source_id: i64,
    posted_at: &str,
    qty: i64,
    unit_cost: i64,
) -> i64 {
    let trx_id = submit_at(
        pool,
        "po_receipt",
        source_id,
        posted_at,
        json!([line(pool_id, "po_receipt_line", qty, unit_cost)]),
    )
    .await;
    sqlx::query_scalar::<_, i64>("SELECT id FROM trx_line WHERE trx_id = $1")
        .bind(trx_id)
        .fetch_one(pool)
        .await
        .expect("trx_line id of receipt")
}

/// Submit a single-line inv_adjustment depletion at `posted_at`; returns the
/// trx_line id.
pub async fn deplete_at(
    pool: &PgPool,
    pool_id: i64,
    source_id: i64,
    posted_at: &str,
    qty: i64,
) -> i64 {
    let trx_id = submit_at(
        pool,
        "inv_adjustment",
        source_id,
        posted_at,
        json!([line(pool_id, "inv_adjustment_line", -qty, 0)]),
    )
    .await;
    sqlx::query_scalar::<_, i64>("SELECT id FROM trx_line WHERE trx_id = $1")
        .bind(trx_id)
        .fetch_one(pool)
        .await
        .expect("trx_line id of depletion")
}

/// One ledger_recalc_step() tick; returns its JSONB report.
pub async fn recalc_step(pool: &PgPool) -> Value {
    sqlx::query_scalar::<_, Value>("SELECT ledger_recalc_step()")
        .fetch_one(pool)
        .await
        .expect("ledger_recalc_step")
}

/// Step until the queue is empty; returns the claimed-pass reports.
pub async fn drain_recalc(pool: &PgPool) -> Vec<Value> {
    let mut reports = Vec::new();
    loop {
        let r = recalc_step(pool).await;
        if r["claimed"] == Value::Bool(false) {
            return reports;
        }
        reports.push(r);
    }
}

/// Mark a pool dirty directly (what a feed apply does), for tests that don't
/// need the real slot delivery.
pub async fn mark_dirty(pool: &PgPool, pool_id: i64) {
    sqlx::query("INSERT INTO recalc_queue (pool_id) VALUES ($1) ON CONFLICT (pool_id) DO NOTHING")
        .bind(pool_id)
        .execute(pool)
        .await
        .expect("mark pool dirty");
}

/// (recalc_generation, settled_through_id, floor set?) for a pool.
pub async fn settlement_of(pool: &PgPool, pool_id: i64) -> Option<(i64, Option<i64>, bool)> {
    sqlx::query_as::<_, (i64, Option<i64>, bool)>(
        "SELECT recalc_generation, settled_through_id, recost_floor_posted_at IS NOT NULL \
           FROM pool_settlement WHERE pool_id = $1",
    )
    .bind(pool_id)
    .fetch_optional(pool)
    .await
    .expect("read pool_settlement")
}

/// Max-generation authoritative unit cost per depletion trx_line.
pub async fn authoritative_of(pool: &PgPool, depletion_id: i64) -> Option<i64> {
    sqlx::query_scalar::<_, i64>(
        "SELECT authoritative_unit_cost FROM cost_settlement \
          WHERE depletion_trx_line_id = $1 \
          ORDER BY recalc_generation DESC LIMIT 1",
    )
    .bind(depletion_id)
    .fetch_optional(pool)
    .await
    .expect("read cost_settlement")
}

// ── Close-phase helpers (ledger_close_period / ledger_settle_pool) ──────────

/// The T09–T14 grid's canonical accounting period: DATE bounds that cover the
/// whole grid day (a period covers posted_at ∈ [start, end + 1) in DB time).
pub const PERIOD_START: &str = "2026-07-01";
pub const PERIOD_END: &str = "2026-07-11";

/// Next-period timestamps — the day after the grid, outside PERIOD_END.
pub const N09: &str = "2026-07-12T09:00:00+00:00";
pub const N10: &str = "2026-07-12T10:00:00+00:00";

pub async fn create_period(pool: &PgPool, id: i64, start: &str, end: &str) {
    sqlx::query(
        "INSERT INTO accounting_period (id, start_date, end_date, state) \
         VALUES ($1, $2::date, $3::date, 'open')",
    )
    .bind(id)
    .bind(start)
    .bind(end)
    .execute(pool)
    .await
    .expect("insert accounting_period");
}

/// Close a period, also the first step that makes it pending close. Returns the
/// report of the step after that.
pub async fn close_period(pool: &PgPool, id: i64, actor: &str, force: bool) -> Value {
    let report = close_step(pool, id, actor, force).await;
    if report["step"] != serde_json::json!("pending") {
        return report;
    }
    assert_eq!(report["state"], serde_json::json!("closing"), "{report}");
    close_step(pool, id, actor, force).await
}

/// Close a period with a running feed: call until the period is closed, or until
/// something other than the feed stops the close.
pub async fn close_with_feed(
    pool: &PgPool,
    consumer: &ledger_feed::FeedConsumer,
    id: i64,
    force: bool,
) -> Value {
    for _ in 0..20 {
        ingest_until_current(pool, consumer).await;
        let report = close_step(pool, id, "closer", force).await;
        let next = report["state"] == serde_json::json!("closing")
            && (report["step"] != serde_json::json!("gate")
                || report["gate"]["feed"]["current"] == serde_json::json!(false));
        if !next {
            return report;
        }
    }
    panic!("the close of period {id} does not end");
}

/// One call of ledger_close_period.
pub async fn close_step(pool: &PgPool, id: i64, actor: &str, force: bool) -> Value {
    sqlx::query_scalar::<_, Value>("SELECT ledger_close_period($1, $2, $3)")
        .bind(id)
        .bind(actor)
        .bind(force)
        .fetch_one(pool)
        .await
        .expect("ledger_close_period")
}

/// Call ledger_settle_pool; returns its JSONB report.
pub async fn settle_pool(pool: &PgPool, pool_id: i64) -> Value {
    sqlx::query_scalar::<_, Value>("SELECT ledger_settle_pool($1)")
        .bind(pool_id)
        .fetch_one(pool)
        .await
        .expect("ledger_settle_pool")
}

/// (state, closed_by) of an accounting period.
pub async fn period_state(pool: &PgPool, id: i64) -> (String, Option<String>) {
    sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT state, closed_by FROM accounting_period WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read accounting_period")
}

/// Σ open-layer value for a pool (the authoritative composition the sweep
/// trues the aggregate to).
pub async fn layer_value(pool: &PgPool, pool_id: i64) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(sum(value_sum), 0)::bigint FROM pool_state \
          WHERE pool_id = $1 AND layer_id > 0",
    )
    .bind(pool_id)
    .fetch_one(pool)
    .await
    .expect("sum layer value")
}

// ── Backpressure helpers (recalc-c §5, acct-qm7o.7) ─────────────────────────

/// Set the backpressure bound + low-water (per-test tunables; reset_state
/// restores the migration defaults).
pub async fn set_backpressure_bounds(pool: &PgPool, bound: i64, low_water: i64) {
    sqlx::query("UPDATE recalc_backpressure_config SET bound_events = $1, low_water = $2")
        .bind(bound)
        .bind(low_water)
        .execute(pool)
        .await
        .expect("set backpressure bounds");
}

/// The pool's unsettled-event counter; None when no backlog row exists.
pub async fn backlog_of(pool: &PgPool, pool_id: i64) -> Option<i64> {
    sqlx::query_scalar::<_, i64>("SELECT pending_events FROM recalc_backlog WHERE pool_id = $1")
        .bind(pool_id)
        .fetch_optional(pool)
        .await
        .expect("read recalc_backlog")
}

/// The pool's throttle entry (engage_events); None when not throttled.
pub async fn throttled(pool: &PgPool, pool_id: i64) -> Option<i64> {
    sqlx::query_scalar::<_, i64>(
        "SELECT engage_events FROM recalc_backpressure WHERE pool_id = $1",
    )
    .bind(pool_id)
    .fetch_optional(pool)
    .await
    .expect("read recalc_backpressure")
}

// ── Reference walk (oracle) ──────────────────────────────────────────────────

/// What [`reference_walk`] derives from one pool's stream.
pub struct ReferenceWalk {
    /// (depletion id, authoritative value), in stream order.
    pub costings: Vec<(i64, i64)>,
    /// Open layers as (receipt id, qty, value), oldest first.
    pub layers: Vec<(i64, i64, i64)>,
    /// Issued units that no receipt supplied, and their observed-cost value.
    pub short_qty: i64,
    pub short_value: i64,
}

/// Independent strict walk (shares only banker_div with the engine). It moves
/// every unit on its own: a receipt unit goes to the oldest issue that still waits
/// for one, else into stock, and an issue unit takes one from stock, else waits.
/// The units that one issue takes from one receipt then get their share of the
/// value that the receipt has left. Events: (trx_line_id, signed qty, the value of
/// a receipt or the observed unit cost of an issue) in (posted_at, id) order.
pub fn reference_walk(newest_first: bool, events: &[(i64, i64, i64)]) -> ReferenceWalk {
    let mut stock: VecDeque<i64> = VecDeque::new(); // receipt id per unit
    let mut waiting: VecDeque<usize> = VecDeque::new(); // issue index per missing unit
    let mut left: HashMap<i64, (i64, i64)> = HashMap::new(); // receipt id → (qty, value)
    let mut issues: Vec<(i64, i64, i64)> = Vec::new(); // (id, observed, value)
    for &(id, qty, amount) in events {
        let mut taken: Vec<(usize, i64)> = Vec::new(); // (issue index, receipt id) per unit
        if qty > 0 {
            left.insert(id, (qty, amount));
        } else {
            issues.push((id, amount, 0));
        }
        for _ in 0..qty.abs() {
            if qty > 0 {
                match waiting.pop_front() {
                    Some(issue) => taken.push((issue, id)),
                    None => stock.push_back(id),
                }
                continue;
            }
            match if newest_first { stock.pop_back() } else { stock.pop_front() } {
                Some(receipt) => taken.push((issues.len() - 1, receipt)),
                None => waiting.push_back(issues.len() - 1),
            }
        }
        for units in taken.chunk_by(|a, b| a == b) {
            let (issue, receipt) = units[0];
            let (qty, value) = left[&receipt];
            let n = units.len() as i64;
            let share = banker_div(value as i128 * n as i128, qty);
            issues[issue].2 += share;
            left.insert(receipt, (qty - n, value - share));
        }
    }
    let short_value: i64 = waiting.iter().map(|&i| issues[i].1).sum();
    for &i in &waiting {
        issues[i].2 += issues[i].1;
    }
    let mut open: Vec<i64> = stock.into();
    open.dedup();
    ReferenceWalk {
        costings: issues.iter().map(|&(id, _, value)| (id, value)).collect(),
        layers: open.into_iter().map(|id| (id, left[&id].0, left[&id].1)).collect(),
        short_qty: waiting.len() as i64,
        short_value,
    }
}

/// The engine's recorded open shortage for a pool: (quantity, value).
pub async fn open_shortage(pool: &PgPool, pool_id: i64) -> (i64, i64) {
    sqlx::query_as("SELECT short_qty, short_value FROM pool_settlement WHERE pool_id = $1")
        .bind(pool_id)
        .fetch_optional(pool)
        .await
        .expect("read open shortage")
        .unwrap_or((0, 0))
}

/// One entry of an average cost pool for [`reference_average`].
#[derive(Clone, Debug)]
pub struct AverageEntry {
    pub id: i64,
    pub qty: i64,
    pub unit_cost: i64,
    /// The total value of a receipt or of a manual adjustment, else 0.
    pub value: i64,
    /// The shipment of a transfer receipt.
    pub shipment: Option<i64>,
    /// First day of the range that shares one average. None = moving.
    pub range: Option<i64>,
}

/// What [`reference_average`] derives from one average cost pool's stream.
pub struct ReferenceAverage {
    /// (issue id, exact value), in stream order.
    pub costings: Vec<(i64, i64)>,
    /// Stock left at the end: (qty, value).
    pub stock: (i64, i64),
    /// Issued units that no receipt supplied: (qty, observed-cost value).
    pub short: (i64, i64),
    /// Adjustments that no stock can carry: (earliest id, value).
    pub unapplied: Option<(i64, i64)>,
}

/// Independent weighted average (shares only banker_div with the engine). Each
/// missing unit is one item in a list. Entries in (posted_at, id) order.
pub fn reference_average(entries: &[AverageEntry]) -> ReferenceAverage {
    let mut stock = (0i64, 0i64);
    let mut waiting: VecDeque<usize> = VecDeque::new();
    let mut costings: Vec<(i64, i64)> = Vec::new();
    let mut observed: Vec<i64> = Vec::new();
    let mut unapplied: Option<(i64, i64)> = None;
    let mut at = 0;
    while at < entries.len() {
        let mut end = at + 1;
        while entries[at].range.is_some()
            && end < entries.len()
            && entries[end].range == entries[at].range
        {
            end += 1;
        }
        let range = &entries[at..end];
        at = end;

        for e in range.iter().filter(|e| e.qty > 0) {
            let (mut qty, mut value) = (e.qty, e.value);
            while qty > 0 && !waiting.is_empty() {
                // All units that one issue still waits for, as far as they go.
                let issue = waiting[0];
                let n = waiting.iter().take(qty as usize).filter(|&&i| i == issue).count();
                waiting.drain(..n);
                let part = banker_div(value as i128 * n as i128, qty);
                costings[issue].1 += part;
                (qty, value) = (qty - n as i64, value - part);
            }
            stock = (stock.0 + qty, stock.1 + value);
        }
        let value: i64 = range.iter().filter(|e| e.qty == 0).map(|e| e.value).sum();
        if value != 0 {
            if range[0].range.is_some() && stock.0 > 0 && stock.1 + value >= 0 {
                stock.1 += value;
            } else {
                let first = range.iter().find(|e| e.qty == 0).unwrap().id;
                let (id, open) = unapplied.unwrap_or((first, 0));
                unapplied = Some((id, open + value));
            }
        }
        for e in range.iter().filter(|e| e.qty < 0) {
            let supplied = stock.0.min(-e.qty);
            let value = match supplied {
                0 => 0,
                n if n == stock.0 => stock.1,
                n => banker_div(stock.1 as i128 * n as i128, stock.0),
            };
            stock = (stock.0 - supplied, stock.1 - value);
            costings.push((e.id, value));
            observed.push(e.unit_cost);
            waiting.extend(std::iter::repeat_n(costings.len() - 1, (-e.qty - supplied) as usize));
        }
    }
    let short = (waiting.len() as i64, waiting.iter().map(|&i| observed[i]).sum());
    for &i in &waiting {
        costings[i].1 += observed[i];
    }
    ReferenceAverage { costings, stock, short, unapplied }
}

/// The value of each transfer receipt, from the values of the shipments in
/// `costings`. The receipts of one shipment share its value in id order, each up
/// to the rounded value of all units so far.
fn transfer_shares(
    receipts: &mut [&mut AverageEntry],
    shipped: &HashMap<i64, i64>,
    costings: &HashMap<i64, i64>,
) {
    receipts.sort_by_key(|r| r.id);
    let mut before: HashMap<i64, (i64, i64)> = HashMap::new(); // shipment → (units, value)
    for r in receipts {
        let s = r.shipment.unwrap();
        let (units, value) = before.get(&s).copied().unwrap_or((0, 0));
        let total = costings.get(&s).copied().unwrap_or(0);
        let upto = banker_div(total as i128 * (units + r.qty) as i128, shipped[&s]);
        r.value = upto - value;
        before.insert(s, (units + r.qty, upto));
    }
}

/// The streams of all pools of an item, with the final value of each transfer
/// receipt. It costs every pool again and again, until the values that the
/// transfers carry come to rest. Without a circle that needs one round per
/// transfer at most. The costs of a pool that depends on a circle mean nothing.
pub async fn item_entries(pool: &PgPool, sku_id: i64) -> BTreeMap<i64, Vec<AverageEntry>> {
    let pools: Vec<(i64, String)> =
        sqlx::query_as("SELECT id, method::text FROM pool WHERE sku_id = $1 ORDER BY id")
            .bind(sku_id)
            .fetch_all(pool)
            .await
            .unwrap();
    let mut streams = BTreeMap::new();
    for (id, _) in &pools {
        streams.insert(*id, pool_entries(pool, *id).await);
    }
    let all = || streams.values().flatten();
    let shipped: HashMap<i64, i64> = all().filter(|e| e.qty < 0).map(|e| (e.id, -e.qty)).collect();
    let transfers = all().filter(|e| e.shipment.is_some()).count();
    for _ in 0..=transfers {
        let mut costings: HashMap<i64, i64> = HashMap::new();
        for (id, method) in &pools {
            costings.extend(match method.as_str() {
                "wac" => reference_average(&streams[id]).costings,
                _ => reference_walk(method == "lifo", &strict_events(&streams[id])).costings,
            });
        }
        let mut receipts: Vec<&mut AverageEntry> =
            streams.values_mut().flatten().filter(|e| e.shipment.is_some()).collect();
        transfer_shares(&mut receipts, &shipped, &costings);
    }
    streams
}

/// The entries of a FIFO or LIFO pool for [`reference_walk`].
pub fn strict_events(entries: &[AverageEntry]) -> Vec<(i64, i64, i64)> {
    entries
        .iter()
        .map(|e| (e.id, e.qty, if e.qty > 0 { e.value } else { e.unit_cost }))
        .collect()
}

/// The physical stream of an average cost pool.
pub async fn average_entries(pool: &PgPool, pool_id: i64) -> Vec<AverageEntry> {
    let sku_id = sqlx::query_scalar("SELECT sku_id FROM pool WHERE id = $1")
        .bind(pool_id)
        .fetch_one(pool)
        .await
        .unwrap();
    item_entries(pool, sku_id).await.remove(&pool_id).unwrap()
}

/// The pools of an item whose cost depends on a circle of transfers. A plain
/// search: follow every receipt to its shipment, and from there to every receipt
/// that the shipment's cost can depend on.
pub fn circle_pools(streams: &BTreeMap<i64, Vec<AverageEntry>>) -> Vec<i64> {
    fn walk(
        streams: &BTreeMap<i64, Vec<AverageEntry>>,
        e: &AverageEntry,
        path: &mut Vec<i64>,
        free: &mut HashSet<i64>,
    ) -> bool {
        let Some(shipment) = e.shipment else { return false };
        if free.contains(&e.id) {
            return false;
        }
        if path.contains(&e.id) {
            return true;
        }
        let stream = streams.values().find(|s| s.iter().any(|x| x.id == shipment)).unwrap();
        let at = stream.iter().position(|x| x.id == shipment).unwrap();
        let demand: i64 = stream
            .iter()
            .enumerate()
            .filter(|(i, x)| x.qty < 0 && *i <= at)
            .map(|(_, x)| -x.qty)
            .sum();
        let mut supply = 0;
        path.push(e.id);
        for (i, x) in stream.iter().enumerate().filter(|(_, x)| x.qty > 0) {
            let same_range = x.range.is_some() && x.range == stream[at].range;
            if (i < at || same_range || supply < demand) && walk(streams, x, path, free) {
                return true;
            }
            supply += x.qty;
        }
        path.pop();
        free.insert(e.id);
        false
    }
    let mut free = HashSet::new();
    streams
        .iter()
        .filter(|(_, s)| s.iter().any(|e| walk(streams, e, &mut Vec::new(), &mut free)))
        .map(|(id, _)| *id)
        .collect()
}

/// The stream of one pool, with the recorded value of each receipt. The ranges
/// come from the configuration tables, in days since 1970, and not from the SQL
/// function that the engine uses.
async fn pool_entries(pool: &PgPool, pool_id: i64) -> Vec<AverageEntry> {
    let rules: Vec<(Option<i64>, String, Option<i32>)> = sqlx::query_as(
        "SELECT CASE WHEN isfinite(r.effective_from) \
                     THEN extract(epoch FROM r.effective_from::timestamp)::bigint / 86400 END, \
                r.average_range::text, r.range_days \
           FROM average_cost_range r JOIN pool p ON p.sku_id = r.sku_id \
          WHERE p.id = $1 ORDER BY r.effective_from",
    )
    .bind(pool_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let periods: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT extract(epoch FROM start_date::timestamp)::bigint / 86400, \
                extract(epoch FROM end_date::timestamp)::bigint / 86400 \
           FROM accounting_period",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let range_of = |day: i64| -> Option<i64> {
        let (from, range, days) =
            rules.iter().rfind(|(from, _, _)| from.is_none_or(|from| from <= day))?;
        let period = periods.iter().find(|p| p.0 <= day && day <= p.1).map(|p| p.0).or_else(|| {
            periods.iter().filter(|p| p.1 < day).map(|p| p.1 + 1).max()
        });
        let first = (*from).max(period);
        match range.as_str() {
            "moving" => None,
            "period" => Some(first.unwrap_or(i64::MIN)),
            // Walk from the first day of the period, one range after another.
            "days" => Some(first.map_or(i64::MIN, |first| {
                (first..=day).step_by(days.unwrap() as usize).last().unwrap()
            })),
            other => panic!("unknown range {other}"),
        }
    };
    let rows: Vec<(i64, i64, i64, i64, i64, Option<i64>)> = sqlx::query_as(
        "SELECT id, qty, unit_cost, \
                COALESCE(value_amount, 0), \
                floor(extract(epoch FROM posted_at) / 86400)::bigint, shipment_line_id \
           FROM trx_line WHERE pool_id = $1 AND line_type <> 'cost_adjustment_line' \
          ORDER BY posted_at, id",
    )
    .bind(pool_id)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(|(id, qty, unit_cost, value, day, shipment)| AverageEntry {
            id,
            qty,
            unit_cost,
            value,
            shipment,
            range: range_of(day),
        })
        .collect()
}

/// Set the range of an item. `from` is a date or '-infinity'. `range` is
/// `moving`, `period` or a number of days.
pub async fn set_average_range(
    pool: &PgPool,
    sku_id: i64,
    from: &str,
    range: &str,
) -> Result<(), sqlx::Error> {
    let days: Option<i32> = range.parse().ok();
    sqlx::query(
        "INSERT INTO average_cost_range (sku_id, effective_from, average_range, range_days) \
         VALUES ($1, $2::date, $3::average_range, $4) \
         ON CONFLICT (sku_id, effective_from) DO UPDATE \
            SET average_range = EXCLUDED.average_range, range_days = EXCLUDED.range_days",
    )
    .bind(sku_id)
    .bind(from)
    .bind(if days.is_some() { "days" } else { range })
    .bind(days)
    .execute(pool)
    .await
    .map(|_| ())
}

/// The payload of a manual average cost adjustment.
pub fn adjustment_line(pool_id: i64, value: i64) -> Value {
    json!({"pool_id": pool_id, "line_type": "manual_adjustment_line",
           "qty": 0, "value": value})
}

/// Submit a manual average cost adjustment.
pub async fn adjust_at(
    pool: &PgPool,
    pool_id: i64,
    source_id: i64,
    posted_at: &str,
    value: i64,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT ledger_submit_trx('manual_adjustment', $1, $2, $3::jsonb)")
        .bind(source_id)
        .bind(posted_at)
        .bind(json!([adjustment_line(pool_id, value)]))
        .fetch_one(pool)
        .await
}

/// Submit one line; returns the trx_line id.
pub async fn submit_line(
    pool: &PgPool,
    trx_type: &str,
    source_id: i64,
    posted_at: &str,
    line: Value,
) -> Result<i64, sqlx::Error> {
    let trx: i64 = sqlx::query_scalar("SELECT ledger_submit_trx($1, $2, $3, $4::jsonb)")
        .bind(trx_type)
        .bind(source_id)
        .bind(posted_at)
        .bind(json!([line]))
        .fetch_one(pool)
        .await?;
    sqlx::query_scalar("SELECT id FROM trx_line WHERE trx_id = $1").bind(trx).fetch_one(pool).await
}

/// Ship `qty` units out of a pool; returns the shipment line.
pub async fn ship_at(
    pool: &PgPool,
    pool_id: i64,
    source_id: i64,
    posted_at: &str,
    qty: i64,
) -> Result<i64, sqlx::Error> {
    let line = line(pool_id, "transfer_shipment_line", -qty, 0);
    submit_line(pool, "transfer_shipment", source_id, posted_at, line).await
}

/// The payload of a transfer receipt.
pub fn arrival_line(pool_id: i64, shipment: i64, qty: i64) -> Value {
    json!({"pool_id": pool_id, "line_type": "transfer_receipt_line", "source_id": 1,
           "qty": qty, "shipment_line_id": shipment})
}

/// Receive `qty` units of a shipment into a pool; returns the receipt line.
pub async fn arrive_at(
    pool: &PgPool,
    pool_id: i64,
    source_id: i64,
    posted_at: &str,
    shipment: i64,
    qty: i64,
) -> Result<i64, sqlx::Error> {
    let line = arrival_line(pool_id, shipment, qty);
    submit_line(pool, "transfer_receipt", source_id, posted_at, line).await
}

/// Every settled-state rule of a FIFO or LIFO pool that the engine brought to the
/// head of its stream `entries`. All values are exact.
pub async fn assert_strict_settled(
    pool: &PgPool,
    pool_id: i64,
    newest_first: bool,
    entries: &[AverageEntry],
    tag: &str,
) {
    if entries.is_empty() {
        return;
    }
    let reference = reference_walk(newest_first, &strict_events(entries));
    for &(id, value) in &reference.costings {
        let issue = entries.iter().find(|e| e.id == id).unwrap();
        let qty = -issue.qty;
        let observed = qty * issue.unit_cost;
        let what = format!("{tag}: pool {pool_id} issue {id}");
        // Every generation: cost, previous cost, and whether it has a journal row.
        let chain: Vec<(i64, i64, i64, bool)> = sqlx::query_as(
            "SELECT authoritative_value, authoritative_unit_cost, prior_value, \
                    adjustment_posting_line_id IS NOT NULL \
               FROM cost_settlement WHERE depletion_trx_line_id = $1 ORDER BY recalc_generation",
        )
        .bind(id)
        .fetch_all(pool)
        .await
        .unwrap();
        let last = chain.last().unwrap_or_else(|| panic!("{what}: not settled"));
        assert_eq!((last.0, last.1), (value, banker_div(value as i128, qty)), "{what}: cost");
        let mut prior = observed;
        for &(cost, _, before, posted) in &chain {
            assert_eq!(before, prior, "{what}: previous cost");
            assert_eq!(posted, cost != before, "{what}: a journal row if the cost moved");
            prior = cost;
        }
        let journal: i64 = sqlx::query_scalar(
            "SELECT COALESCE(sum(CASE WHEN g.credit_account = $2 THEN g.amount ELSE -g.amount END), 0)::bigint \
               FROM trx_line l JOIN posting_line g ON g.trx_line_id = l.id \
              WHERE l.id = $1 OR l.source_trx_line_id = $1",
        )
        .bind(id)
        .bind(INV_ACCT)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(journal, value, "{what}: journal");
        let (drawn, draws): (i64, i64) = sqlx::query_as(
            "SELECT COALESCE(sum(qty), 0)::bigint, COALESCE(sum(value), 0)::bigint \
               FROM cost_layer_consumption \
              WHERE depletion_trx_line_id = $1 \
                AND recalc_generation = (SELECT max(recalc_generation) FROM cost_settlement \
                                          WHERE depletion_trx_line_id = $1)",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(draws + (qty - drawn) * issue.unit_cost, value, "{what}: draws");
    }
    let mut layers: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT layer_id, qty, value_sum FROM pool_state WHERE pool_id = $1 AND layer_id > 0",
    )
    .bind(pool_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected = reference.layers;
    layers.sort_unstable();
    expected.sort_unstable();
    assert_eq!(layers, expected, "{tag}: layers, pool {pool_id}");
    let short = (reference.short_qty, reference.short_value);
    assert_eq!(open_shortage(pool, pool_id).await, short, "{tag}: shortage, pool {pool_id}");
    assert!(short.0 == 0 || expected.is_empty(), "{tag}: short with a layer, pool {pool_id}");
    let (qty, _, value) = aggregate(pool, pool_id).await.expect("aggregate");
    let stock: (i64, i64) =
        expected.iter().fold((0, 0), |sum, l| (sum.0 + l.1, sum.1 + l.2));
    assert_eq!((qty, value), (stock.0 - short.0, stock.1 - short.1), "{tag}: stock, pool {pool_id}");
    assert_eq!(pool_journal(pool, pool_id).await, value, "{tag}: inventory account, pool {pool_id}");
    let settled = settlement_of(pool, pool_id).await.expect("settled pool has a row");
    assert_eq!((settled.1, settled.2), (entries.last().map(|e| e.id), false), "{tag}: frontier, pool {pool_id}");
    assert_transfer_receipts(pool, pool_id, entries, tag).await;
}

/// The journal rows of each transfer receipt of a pool, with the corrections, add
/// up to the value that `entries` gives it.
pub async fn assert_transfer_receipts(
    pool: &PgPool,
    pool_id: i64,
    entries: &[AverageEntry],
    tag: &str,
) {
    let mut booked: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT r.id, COALESCE(j.value, 0)::bigint \
           FROM trx_line r \
           LEFT JOIN LATERAL ( \
               SELECT sum(CASE WHEN g.debit_account = $2 THEN g.amount ELSE -g.amount END) AS value \
                 FROM trx_line l JOIN posting_line g ON g.trx_line_id = l.id \
                WHERE l.id = r.id OR l.source_trx_line_id = r.id) j ON true \
          WHERE r.pool_id = $1 AND r.shipment_line_id IS NOT NULL",
    )
    .bind(pool_id)
    .bind(INV_ACCT)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected: Vec<(i64, i64)> =
        entries.iter().filter(|e| e.shipment.is_some()).map(|e| (e.id, e.value)).collect();
    booked.sort_unstable();
    expected.sort_unstable();
    assert_eq!(booked, expected, "{tag}: transfer receipts, pool {pool_id}");
}

/// Every settled-state rule of an average cost pool that the engine brought to
/// the head of its stream.
pub async fn assert_average_settled(pool: &PgPool, pool_id: i64, tag: &str) {
    let entries = average_entries(pool, pool_id).await;
    let Some(head) = entries.last().map(|e| e.id) else { return };
    let reference = reference_average(&entries);

    // The recorded value of each issue, and what its journal rows add up to.
    let recorded: Vec<(i64, Option<i64>, i64)> = sqlx::query_as(
        "SELECT i.id, \
                (SELECT cs.authoritative_value FROM cost_settlement cs \
                  WHERE cs.depletion_trx_line_id = i.id \
                  ORDER BY cs.recalc_generation DESC LIMIT 1), \
                (SELECT sum(CASE WHEN p.credit_account = $2 THEN p.amount ELSE -p.amount END) \
                   FROM trx_line l JOIN posting_line p ON p.trx_line_id = l.id \
                  WHERE l.id = i.id OR l.source_trx_line_id = i.id)::bigint \
           FROM trx_line i \
          WHERE i.pool_id = $1 AND i.line_type <> 'cost_adjustment_line' AND i.qty < 0 \
          ORDER BY i.posted_at, i.id",
    )
    .bind(pool_id)
    .bind(INV_ACCT)
    .fetch_all(pool)
    .await
    .unwrap();
    let expected: Vec<(i64, Option<i64>, i64)> =
        reference.costings.iter().map(|&(id, v)| (id, Some(v), v)).collect();
    assert_eq!(recorded, expected, "{tag}: issue values and journal, pool {pool_id}");
    assert_transfer_receipts(pool, pool_id, &entries, tag).await;

    let (settled, short): ((i64, i64), (i64, i64)) = {
        let r: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT settled_qty, settled_value, short_qty, short_value \
               FROM pool_settlement WHERE pool_id = $1",
        )
        .bind(pool_id)
        .fetch_one(pool)
        .await
        .unwrap();
        ((r.0, r.1), (r.2, r.3))
    };
    assert_eq!((settled, short), (reference.stock, reference.short), "{tag}: checkpoint {pool_id}");
    let unapplied: (i64, Option<i64>) = sqlx::query_as(
        "SELECT unapplied_value, unapplied_trx_line_id FROM pool_settlement WHERE pool_id = $1",
    )
    .bind(pool_id)
    .fetch_one(pool)
    .await
    .unwrap();
    let open = reference.unapplied.map_or(0, |u| u.1);
    assert_eq!(unapplied, (open, reference.unapplied.map(|u| u.0)), "{tag}: unapplied {pool_id}");
    let (_, frontier, floor) = settlement_of(pool, pool_id).await.unwrap();
    assert_eq!((frontier, floor), (Some(head), false), "{tag}: frontier, pool {pool_id}");

    let (qty, unit_cost, value_sum) = aggregate(pool, pool_id).await.unwrap();
    assert_eq!(
        (qty, value_sum),
        (reference.stock.0 - reference.short.0, reference.stock.1 - reference.short.1 + open),
        "{tag}: aggregate, pool {pool_id}"
    );
    assert!(qty != 0 || value_sum == open, "{tag}: an empty pool has no value, pool {pool_id}");
    if qty > 0 {
        assert_eq!(unit_cost, banker_div(value_sum as i128, qty), "{tag}: average {pool_id}");
    }
    let journal = pool_journal(pool, pool_id).await;
    assert_eq!(journal, value_sum, "{tag}: inventory account == value_sum, pool {pool_id}");
    assert_eq!(layer_value(pool, pool_id).await, 0, "{tag}: no layers, pool {pool_id}");
}

/// The stock that the engine saved at the closed frontier, if there is one, is the
/// stock of an independent calculation of the entries before it.
pub async fn assert_closed_state(pool: &PgPool, pool_id: i64, tag: &str) {
    let row: Option<(i64, bool, Vec<i64>, Vec<i64>, Vec<i64>)> = sqlx::query_as(
        "SELECT (SELECT count(*) FROM trx_line t \
                  WHERE t.pool_id = c.pool_id AND t.posted_at < c.closed_before \
                    AND t.line_type <> 'cost_adjustment_line'), \
                closed_before <= (SELECT (max(end_date) + 1)::timestamp AT TIME ZONE 'UTC' \
                                    FROM accounting_period WHERE state = 'closed'), \
                layer_ids, qtys, layer_values \
           FROM pool_closed_state c WHERE pool_id = $1",
    )
    .bind(pool_id)
    .fetch_optional(pool)
    .await
    .unwrap();
    let Some((before, closed, ids, qtys, values)) = row else { return };
    assert!(closed, "{tag}: saved stock of an open period, pool {pool_id}");
    let method: String = sqlx::query_scalar("SELECT method::text FROM pool WHERE id = $1")
        .bind(pool_id)
        .fetch_one(pool)
        .await
        .unwrap();
    let entries = average_entries(pool, pool_id).await;
    let entries = &entries[..before as usize];
    let expected = if method == "wac" {
        let stock = reference_average(entries).stock;
        vec![(0, stock.0, stock.1)]
    } else {
        reference_walk(method == "lifo", &strict_events(entries)).layers
    };
    let saved: Vec<(i64, i64, i64)> =
        ids.into_iter().zip(qtys).zip(values).map(|((id, qty), value)| (id, qty, value)).collect();
    assert_eq!(saved, expected, "{tag}: saved stock, pool {pool_id}");
}

/// Seed `METHODS`-style pools 1..=n. A std pool gets a standard cost.
pub async fn seed_method_pools(pool: &PgPool, methods: &[&str]) {
    for (i, method) in methods.iter().enumerate() {
        let id = i as i64 + 1;
        let f = seed_pool(pool, id, id, id, method, "running_avg").await;
        if *method == "std" {
            set_standard_cost(pool, &f, 50).await;
        }
    }
}
