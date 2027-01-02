//! Acceptance tests for the saved stock at the closed frontier (acct-m0ab.3,
//! design-v3.2 §5.1f): which entries a pass reads, and when it must read all.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

/// Method and, for average cost, its range.
const KINDS: [(&str, &str); 4] =
    [("fifo", "moving"), ("lifo", "moving"), ("wac", "moving"), ("wac", "period")];
const N08: &str = "2026-07-12T08:00:00+00:00";
const A08: &str = "2026-08-01T08:00:00+00:00";
const A09: &str = "2026-08-01T09:00:00+00:00";

/// One pool and two periods, 2026-07-01 to -11 and 2026-07-12 to -31. The first one
/// has four entries.
async fn seed(pool: &PgPool, kind: (&str, &str)) -> ledger_feed::FeedConsumer {
    reset_state(pool).await;
    let feed = reset_feed(pool).await;
    seed_pool(pool, 1, 1, 1, kind.0, "running_avg").await;
    if kind.0 == "wac" {
        set_average_range(pool, 1, "-infinity", kind.1).await.unwrap();
    }
    create_period(pool, 1, PERIOD_START, PERIOD_END).await;
    create_period(pool, 2, "2026-07-12", "2026-07-31").await;
    receipt_at(pool, 1, 1, T09, 10, 100).await;
    receipt_at(pool, 1, 2, T10, 10, 301).await;
    deplete_at(pool, 1, 3, T11, 4).await;
    deplete_at(pool, 1, 4, T12, 3).await;
    feed
}

/// Deliver everything and run the engine until it is at rest. Returns
/// (from_closed_state, events) of each full replay.
async fn rest(pool: &PgPool, feed: &ledger_feed::FeedConsumer) -> Vec<(bool, i64)> {
    let mut replays = Vec::new();
    for _ in 0..2 {
        ingest_all(feed).await;
        for r in drain_recalc(pool).await {
            if r["full_replay"] == json!(true) {
                replays.push((r["from_closed_state"] == json!(true), r["events"].as_i64().unwrap()));
            }
        }
    }
    replays
}

async fn close(pool: &PgPool, feed: &ledger_feed::FeedConsumer, id: i64) {
    let report = close_with_feed(pool, feed, id, true).await;
    assert_eq!(report["closed"], json!(true), "{report}");
}

async fn reopen(pool: &PgPool, id: i64) {
    let report: Value = sqlx::query_scalar("SELECT ledger_reopen_period($1, 'ops', 'test')")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(report["reopened"], json!(true), "{report}");
}

async fn check(pool: &PgPool, kind: (&str, &str)) {
    let tag = format!("{kind:?}");
    if kind.0 == "wac" {
        assert_average_settled(pool, 1, &tag).await;
    } else {
        let entries = average_entries(pool, 1).await;
        assert_strict_settled(pool, 1, kind.0 == "lifo", &entries, &tag).await;
    }
    assert_closed_state(pool, 1, &tag).await;
}

async fn saved(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT (closed_before AT TIME ZONE 'UTC')::date::text FROM pool_closed_state",
    )
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// The first late entry after a close reads everything and saves the stock. Each
/// later one reads only the entries after the close. After the next close, the
/// replay starts at the older stock and saves a newer one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_late_entry_reads_only_the_entries_after_the_close() {
    let pool = connect_pool().await;
    for kind in KINDS {
        let feed = seed(&pool, kind).await;
        close(&pool, &feed, 1).await;
        assert_eq!(saved(&pool).await, None, "a close saves nothing");

        deplete_at(&pool, 1, 5, N10, 5).await;
        assert_eq!(rest(&pool, &feed).await, vec![], "{kind:?}: no late entry, no replay");
        receipt_at(&pool, 1, 6, N09, 2, 907).await;
        assert_eq!(rest(&pool, &feed).await, vec![(false, 6)], "{kind:?}");
        assert_eq!(saved(&pool).await.as_deref(), Some("2026-07-12"));
        check(&pool, kind).await;
        receipt_at(&pool, 1, 7, N08, 2, 55).await;
        assert_eq!(rest(&pool, &feed).await, vec![(true, 3)], "{kind:?}");
        check(&pool, kind).await;

        close(&pool, &feed, 2).await;
        deplete_at(&pool, 1, 8, A09, 4).await;
        receipt_at(&pool, 1, 9, A08, 3, 11).await;
        ingest_all(&feed).await;
        rest(&pool, &feed).await;
        receipt_at(&pool, 1, 10, A08, 3, 13).await;
        rest(&pool, &feed).await;
        assert_eq!(saved(&pool).await.as_deref(), Some("2026-08-01"), "{kind:?}");
        receipt_at(&pool, 1, 11, A08, 3, 17).await;
        assert_eq!(rest(&pool, &feed).await, vec![(true, 4)], "{kind:?}");
        check(&pool, kind).await;
        drop_feed_slot(&pool).await;
    }
}

/// A shortage that is open after the close also makes a full replay, and that one
/// starts at the saved stock too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_shortage_after_the_close_starts_at_the_saved_stock() {
    let pool = connect_pool().await;
    for kind in KINDS {
        let feed = seed(&pool, kind).await;
        close(&pool, &feed, 1).await;
        deplete_at(&pool, 1, 5, N09, 20).await;
        rest(&pool, &feed).await;
        deplete_at(&pool, 1, 6, N10, 1).await;
        rest(&pool, &feed).await;
        receipt_at(&pool, 1, 7, A08, 30, 71).await;
        // The last range of `period` opened with the shortage, so each later pass is
        // a full replay too.
        let replays = rest(&pool, &feed).await;
        assert!(!replays.is_empty() && replays.iter().all(|r| *r == (true, 3)), "{kind:?} {replays:?}");
        check(&pool, kind).await;
        drop_feed_slot(&pool).await;
    }
}

/// A reopen deletes the stock that was saved after the periods that stay closed, and
/// no other. The correction of a reopened period then reaches the later entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_reopen_deletes_only_the_stock_of_the_open_periods() {
    let pool = connect_pool().await;
    for kind in KINDS {
        let feed = seed(&pool, kind).await;
        close(&pool, &feed, 1).await;
        deplete_at(&pool, 1, 5, N10, 5).await;
        rest(&pool, &feed).await;
        receipt_at(&pool, 1, 6, N09, 2, 907).await;
        rest(&pool, &feed).await;
        close(&pool, &feed, 2).await;
        assert_eq!(saved(&pool).await.as_deref(), Some("2026-07-12"));

        reopen(&pool, 2).await;
        assert_eq!(saved(&pool).await.as_deref(), Some("2026-07-12"), "period 1 stays closed");
        receipt_at(&pool, 1, 7, N08, 2, 55).await;
        assert_eq!(rest(&pool, &feed).await, vec![(true, 3)], "{kind:?}");
        check(&pool, kind).await;

        reopen(&pool, 1).await;
        assert_eq!(saved(&pool).await, None, "{kind:?}");
        receipt_at(&pool, 1, 8, "2026-07-11T08:00:00+00:00", 5, 999).await;
        assert_eq!(rest(&pool, &feed).await, vec![(false, 8)], "{kind:?}");
        check(&pool, kind).await;
        for id in [1, 2] {
            close(&pool, &feed, id).await;
        }
        check(&pool, kind).await;
        drop_feed_slot(&pool).await;
    }
}

/// A reseed compares every closed cost again, also if there is a saved stock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_reseed_reads_the_closed_entries() {
    let pool = connect_pool().await;
    for kind in KINDS {
        let feed = seed(&pool, kind).await;
        close(&pool, &feed, 1).await;
        deplete_at(&pool, 1, 5, N10, 5).await;
        rest(&pool, &feed).await;
        receipt_at(&pool, 1, 6, N09, 2, 907).await;
        rest(&pool, &feed).await;
        assert!(saved(&pool).await.is_some());
        sqlx::query("SELECT ledger_feed_reseed()").execute(&pool).await.unwrap();
        assert_eq!(rest(&pool, &feed).await, vec![(false, 6)], "{kind:?}");
        check(&pool, kind).await;
        drop_feed_slot(&pool).await;
    }
}

/// A period closes without an entry that the engine does not know. The next late
/// entry finds that, the pool halts, and the wrong period gives no saved stock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_wrong_closed_period_gives_no_saved_stock() {
    let pool = connect_pool().await;
    for (method, late) in [("fifo", "2026-07-11T08:00:00+00:00"), ("lifo", T10)] {
        seed(&pool, (method, "moving")).await;
        drop_feed_slot(&pool).await;
        set_feed_required(&pool, false).await;
        mark_dirty(&pool, 1).await;
        drain_recalc(&pool).await;
        // Without a feed, nothing tells the engine about this receipt.
        receipt_at(&pool, 1, 5, late, 10, 5).await;
        assert_eq!(close_period(&pool, 1, "ops", true).await["closed"], json!(true));

        let feed = reset_feed(&pool).await;
        deplete_at(&pool, 1, 6, N10, 5).await;
        ingest_all(&feed).await;
        drain_recalc(&pool).await;
        receipt_at(&pool, 1, 7, N09, 2, 907).await;
        ingest_all(&feed).await;
        let report = recalc_step(&pool).await;
        assert_eq!(report["escalated"]["closed_period_id"], json!(1), "{method}: {report}");
        assert_eq!(saved(&pool).await, None, "{method}");
        drop_feed_slot(&pool).await;
    }
}

/// A full replay that ends in a closed period keeps the start of its last range. If
/// the period opens again, a new entry of that range changes the whole range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_range_goes_on_after_a_reopen() {
    let pool = connect_pool().await;
    let kind = ("wac", "period");
    let feed = seed(&pool, kind).await;
    close(&pool, &feed, 1).await;
    sqlx::query("SELECT ledger_feed_reseed()").execute(&pool).await.unwrap();
    assert_eq!(rest(&pool, &feed).await, vec![(false, 4)]);
    assert_eq!(saved(&pool).await.as_deref(), Some("2026-07-12"));
    reopen(&pool, 1).await;
    receipt_at(&pool, 1, 5, T14, 6, 777).await;
    assert_eq!(rest(&pool, &feed).await, vec![], "the entry is not late");
    check(&pool, kind).await;
    drop_feed_slot(&pool).await;
}
