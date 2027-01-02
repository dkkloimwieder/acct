//! Acceptance tests for the wait after a late entry (acct-m0ab.1, design-v3.2
//! §5.3a), and for the two parts that came with it: a pass writes only the layer
//! rows that changed, and `recalc_corrections` counts the corrections.
//!
//! No test sleeps. `age_wait` moves the start of a wait into the past instead.

mod common;

use common::*;
use serde_json::{json, Value};
use sqlx::PgPool;

/// Pools 1..=n of one method with 10@100 and 10@300 received and 4 + 4 issued, all
/// final. Returns the two issues of pool 1.
async fn seed_final(pool: &PgPool, feed: &ledger_feed::FeedConsumer, methods: &[&str]) -> [i64; 2] {
    seed_method_pools(pool, methods).await;
    let mut issues = Vec::new();
    for p in 1..=methods.len() as i64 {
        receipt_at(pool, p, p * 100 + 1, T10, 10, 100).await;
        receipt_at(pool, p, p * 100 + 2, T10, 10, 300).await;
        issues.push(deplete_at(pool, p, p * 100 + 3, T11, 4).await);
        issues.push(deplete_at(pool, p, p * 100 + 4, T12, 4).await);
    }
    ingest_all(feed).await;
    drain_recalc(pool).await;
    ingest_all(feed).await;
    drain_recalc(pool).await;
    set_late_entry_wait(pool, "1 hour").await;
    [issues[0], issues[1]]
}

/// Let the waits look `time` older.
async fn age_wait(pool: &PgPool, time: &str) {
    sqlx::query("UPDATE pool_settlement SET recost_wait_from = recost_wait_from - $1::interval")
        .bind(time)
        .execute(pool)
        .await
        .unwrap();
}

/// (pool, seconds until the wait ends), rounded to the minute.
async fn waiting(pool: &PgPool) -> Vec<(i64, i64)> {
    sqlx::query_as(
        "SELECT pool_id, round(extract(epoch FROM due_at - now()) / 60)::bigint * 60 \
           FROM recalc_waiting ORDER BY pool_id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn generations_of(pool: &PgPool, issue: i64) -> i64 {
    count(pool, &format!("SELECT count(*) FROM cost_settlement WHERE depletion_trx_line_id = {issue}"))
        .await
}

fn claimed(report: &Value) -> Option<i64> {
    report["pool_id"].as_i64()
}

/// Three late receipts within the hour cause one pass and one correction for each
/// issue. A second late entry does not start the wait again, an entry in date
/// order waits with its pool, and another pool does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn one_pass_handles_all_late_entries_of_the_wait() {
    for method in ["fifo", "lifo", "wac"] {
        let pool = connect_pool().await;
        reset_state(&pool).await;
        let feed = reset_feed(&pool).await;
        let [d1, d2] = seed_final(&pool, &feed, &[method, "fifo"]).await;
        // Before the other receipts, or for LIFO after them: these change both issues.
        let (late, earlier) = match method {
            "lifo" => ("2026-07-11T10:30:00+00:00", "2026-07-11T10:20:00+00:00"),
            _ => (T09, "2026-07-11T08:00:00+00:00"),
        };
        let before = (generations_of(&pool, d1).await, generations_of(&pool, d2).await);

        receipt_at(&pool, 1, 1, late, 2, 700).await;
        ingest_all(&feed).await;
        assert_eq!(waiting(&pool).await, vec![(1, 3600)], "{method}");
        assert_eq!(claimed(&recalc_step(&pool).await), None, "{method}: the pool waits");

        age_wait(&pool, "50 minutes").await;
        receipt_at(&pool, 1, 2, late, 2, 900).await;
        receipt_at(&pool, 1, 3, earlier, 2, 500).await;
        let in_order = deplete_at(&pool, 1, 4, T13, 1).await;
        ingest_all(&feed).await;
        assert_eq!(waiting(&pool).await, vec![(1, 600)], "{method}: the first late entry counts");
        assert_eq!(authoritative_of(&pool, in_order).await, None);

        // The other pool has a new entry in date order, and its cost is final now.
        let other = deplete_at(&pool, 2, 5, T13, 1).await;
        ingest_all(&feed).await;
        let (dirty, waits, oldest): (i64, i64, bool) = sqlx::query_as(
            "SELECT dirty_pools, waiting_pools, \
                    oldest_enqueued_at = (SELECT enqueued_at FROM recalc_queue WHERE pool_id = 2) \
               FROM recalc_queue_depth",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((dirty, waits, oldest), (2, 1, true), "the gauge leaves out a pool that waits");
        assert_eq!(claimed(&recalc_step(&pool).await), Some(2), "{method}");
        assert!(authoritative_of(&pool, other).await.is_some());

        age_wait(&pool, "10 minutes").await;
        assert_eq!(waiting(&pool).await, vec![]);
        let passes: Vec<Value> = drain_recalc(&pool).await;
        let passes: Vec<&Value> = passes.iter().filter(|r| claimed(r) == Some(1)).collect();
        assert_eq!(passes.len(), 1, "{method}: one pass for three late entries");
        assert_eq!(passes[0]["full_replay"], json!(true));
        let after = (generations_of(&pool, d1).await, generations_of(&pool, d2).await);
        assert_eq!(after, (before.0 + 1, before.1 + 1), "{method}: one correction each");

        // Nothing is left, and the costs are equal to an independent calculation.
        ingest_all(&feed).await;
        drain_recalc(&pool).await;
        assert_eq!(count(&pool, "SELECT count(*) FROM recalc_queue").await, 0);
        assert_eq!(count(&pool, "SELECT count(recost_wait_from) FROM pool_settlement").await, 0);
        if method == "wac" {
            assert_average_settled(&pool, 1, method).await;
        } else {
            let entries = average_entries(&pool, 1).await;
            assert_strict_settled(&pool, 1, method == "lifo", &entries, method).await;
        }
        drop_feed_slot(&pool).await;
    }
}

/// The wait ends when half of the allowed number of entries waits, so a wait never
/// makes the ledger refuse an entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn many_waiting_entries_end_the_wait() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let feed = reset_feed(&pool).await;
    seed_final(&pool, &feed, &["fifo"]).await;
    set_backpressure_bounds(&pool, 10, 1).await;

    for n in 1..=4 {
        receipt_at(&pool, 1, n, T09, 1, 700).await;
    }
    ingest_all(&feed).await;
    assert_eq!(claimed(&recalc_step(&pool).await), None, "4 entries wait");
    receipt_at(&pool, 1, 5, T13, 1, 700).await;
    ingest_all(&feed).await;
    assert_eq!(claimed(&recalc_step(&pool).await), Some(1), "5 of 10 entries");
    assert_eq!(throttled(&pool, 1).await, None);
    drop_feed_slot(&pool).await;
}

/// A pending close, `ledger_settle_pool`, and the configuration 0 end every wait.
/// With 'infinity' a wait ends in no other way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_close_and_a_request_do_not_wait() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let feed = reset_feed(&pool).await;
    let [d1, _] = seed_final(&pool, &feed, &["fifo"]).await;
    set_late_entry_wait(&pool, "infinity").await;

    receipt_at(&pool, 1, 1, T09, 4, 500).await;
    ingest_all(&feed).await;
    age_wait(&pool, "1 year").await;
    assert_eq!(claimed(&recalc_step(&pool).await), None);
    settle_pool(&pool, 1).await;
    assert_eq!(authoritative_of(&pool, d1).await, Some(500));

    receipt_at(&pool, 1, 2, T09, 4, 600).await;
    ingest_all(&feed).await;
    assert_eq!(claimed(&recalc_step(&pool).await), None);
    set_late_entry_wait(&pool, "0").await;
    assert_eq!(claimed(&recalc_step(&pool).await), Some(1));
    set_late_entry_wait(&pool, "infinity").await;

    // The close without force needs the engine, and the engine does not wait.
    create_period(&pool, 1, PERIOD_START, PERIOD_END).await;
    receipt_at(&pool, 1, 3, "2026-07-11T08:00:00+00:00", 4, 900).await;
    ingest_all(&feed).await;
    assert_eq!(claimed(&recalc_step(&pool).await), None);
    close_step(&pool, 1, "tester", false).await;
    assert_eq!(period_state(&pool, 1).await.0, "closing");
    assert_eq!(claimed(&recalc_step(&pool).await), Some(1));
    assert_eq!(authoritative_of(&pool, d1).await, Some(900));
    drop_feed_slot(&pool).await;
}

/// A location that receives a corrected transfer takes the new cost at once: its
/// shipment already waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_corrected_transfer_does_not_wait_again() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let feed = reset_feed(&pool).await;
    for id in [1, 2] {
        seed_pool(&pool, id, 1, id, "fifo", "running_avg").await;
    }
    receipt_at(&pool, 1, 1, T10, 10, 100).await;
    let shipment = ship_at(&pool, 1, 2, T11, 4).await.unwrap();
    let arrival = arrive_at(&pool, 2, 3, T12, shipment, 4).await.unwrap();
    let sale = deplete_at(&pool, 2, 4, T13, 1).await;
    ingest_all(&feed).await;
    drain_recalc(&pool).await;
    set_late_entry_wait(&pool, "1 hour").await;

    receipt_at(&pool, 1, 5, T09, 10, 70).await;
    ingest_all(&feed).await;
    assert!(drain_recalc(&pool).await.is_empty());
    age_wait(&pool, "1 hour").await;
    let pools: Vec<Option<i64>> = drain_recalc(&pool).await.iter().map(claimed).collect();
    assert_eq!(pools, vec![Some(1), Some(2)]);
    for line in [shipment, arrival, sale] {
        assert_eq!(authoritative_of(&pool, line).await, Some(70));
    }
    drop_feed_slot(&pool).await;
}

/// A late entry that the feed delivers while a pass runs belongs to the next pass,
/// and its wait starts at that time, not at the start of the old wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_late_entry_during_a_pass_starts_a_new_wait() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let feed = reset_feed(&pool).await;
    let [d1, _] = seed_final(&pool, &feed, &["fifo"]).await;
    receipt_at(&pool, 1, 1, T09, 2, 700).await;
    ingest_all(&feed).await;
    age_wait(&pool, "2 hours").await;

    // Another session holds the stock row, so the pass stops after it read the
    // entries and before it writes its settlement.
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pool_state WHERE pool_id = 1 AND layer_id = 0 FOR UPDATE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let engine = pool.clone();
    let pass = tokio::spawn(async move { recalc_step(&engine).await });
    wait_until_blocked(&pool, "ledger_recalc_step").await;
    // An older entry of 5 units, entered by the session that holds the row.
    let trx: i64 = sqlx::query_scalar("SELECT ledger_submit_trx('po_receipt', 2, $1, $2::jsonb)")
        .bind("2026-07-11T08:00:00+00:00")
        .bind(json!([line(1, "po_receipt_line", 5, 900)]))
        .fetch_one(&mut *holder)
        .await
        .unwrap();
    assert!(trx > 0);
    holder.commit().await.unwrap();
    let report = pass.await.unwrap();
    assert_eq!(claimed(&report), Some(1));
    assert_eq!(report["requeued"], json!(true), "the pass did not read the entry: {report}");

    assert_eq!(waiting(&pool).await, vec![(1, 3600)]);
    ingest_all(&feed).await;
    assert_eq!(waiting(&pool).await, vec![(1, 3600)]);
    assert_eq!(claimed(&recalc_step(&pool).await), None);
    age_wait(&pool, "1 hour").await;
    drain_recalc(&pool).await;
    assert_eq!(authoritative_of(&pool, d1).await, Some(900));
    drop_feed_slot(&pool).await;
}

/// `settle` itself keeps the floor that the feed lowered during the pass, and gives
/// it a new wait. A floor without a wait stays without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_floor_that_survives_a_pass_waits_from_then() {
    for waits in [true, false] {
        let pool = connect_pool().await;
        reset_state(&pool).await;
        let feed = reset_feed(&pool).await;
        seed_final(&pool, &feed, &["fifo"]).await;
        receipt_at(&pool, 1, 1, T09, 2, 700).await;
        ingest_all(&feed).await;
        if waits {
            age_wait(&pool, "2 hours").await;
        } else {
            sqlx::query("UPDATE pool_settlement SET recost_wait_from = NULL")
                .execute(&pool)
                .await
                .unwrap();
        }

        // What the feed writes for an older entry while the pass runs.
        let mut feed_tx = pool.begin().await.unwrap();
        sqlx::query(
            "UPDATE pool_settlement SET recost_floor_posted_at = '2026-07-11T08:00:00+00:00' \
              WHERE pool_id = 1",
        )
        .execute(&mut *feed_tx)
        .await
        .unwrap();
        let engine = pool.clone();
        let pass = tokio::spawn(async move { recalc_step(&engine).await });
        wait_until_blocked(&pool, "ledger_recalc_step").await;
        feed_tx.commit().await.unwrap();
        assert_eq!(pass.await.unwrap()["floor_pending"], json!(true));

        let expected = if waits { vec![(1, 3600)] } else { vec![] };
        assert_eq!(waiting(&pool).await, expected, "waits: {waits}");
        drop_feed_slot(&pool).await;
    }
}

/// A pass writes a layer row only if the layer changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn a_pass_writes_only_the_layers_that_changed() {
    async fn rows(pool: &PgPool) -> Vec<(i64, i64, i64, String)> {
        sqlx::query_as(
            "SELECT layer_id, qty, value_sum, xmin::text || ctid::text FROM pool_state \
              WHERE pool_id = 1 AND layer_id > 0 ORDER BY layer_id",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }
    let pool = connect_pool().await;
    reset_state(&pool).await;
    seed_method_pools(&pool, &["fifo"]).await;
    let mut layers = Vec::new();
    for n in 1..=4 {
        layers.push(receipt_at(&pool, 1, n, T10, 10, n * 100).await);
    }
    settle_pool(&pool, 1).await;
    let before = rows(&pool).await;
    assert_eq!(before.len(), 4);

    // 13 units: layer 1 is used up, layer 2 has 7 left, 3 and 4 stay.
    deplete_at(&pool, 1, 5, T11, 13).await;
    let new = receipt_at(&pool, 1, 6, T12, 5, 900).await;
    settle_pool(&pool, 1).await;
    let after = rows(&pool).await;
    let values: Vec<(i64, i64, i64)> = after.iter().map(|r| (r.0, r.1, r.2)).collect();
    assert_eq!(
        values,
        vec![(layers[1], 7, 1_400), (layers[2], 10, 3_000), (layers[3], 10, 4_000), (new, 5, 4_500)]
    );
    assert_eq!(after[1..3], before[2..4], "an unchanged layer keeps its row version");
    assert_ne!(after[0].3, before[1].3);

    // The pool empties: no row is left.
    deplete_at(&pool, 1, 7, T13, 32).await;
    settle_pool(&pool, 1).await;
    assert!(rows(&pool).await.is_empty());
}

/// `recalc_corrections` counts both sides for the last 24 hours.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_gauge_counts_corrections() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    seed_method_pools(&pool, &["fifo", "fifo"]).await;
    let times: Vec<String> = sqlx::query_scalar(
        "SELECT to_char((now() - h * interval '1 hour') AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
           FROM unnest(ARRAY[30, 5, 4, 3]) h",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    for p in [1, 2] {
        receipt_at(&pool, p, p * 10 + 1, &times[0], 10, 100).await;
    }
    // The estimate is the average 200, and the final cost is 100: one correction.
    receipt_at(&pool, 1, 1, &times[1], 10, 300).await;
    deplete_at(&pool, 1, 2, &times[2], 5).await;
    deplete_at(&pool, 2, 3, &times[3], 5).await;
    for p in [1, 2] {
        settle_pool(&pool, p).await;
    }
    let gauge: Vec<(i64, i64, i64)> =
        sqlx::query_as("SELECT pool_id, entries, corrections FROM recalc_corrections ORDER BY 1")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(gauge, vec![(1, 2, 1)], "the entry of 30 hours ago and pool 2 do not count");
}

/// The configuration always has its one row, and no negative wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn the_configuration_keeps_one_valid_row() {
    let pool = connect_pool().await;
    for sql in [
        "DELETE FROM recalc_config",
        "TRUNCATE recalc_config",
        "INSERT INTO recalc_config DEFAULT VALUES",
        "UPDATE recalc_config SET late_entry_wait = '-1 second'",
    ] {
        assert!(sqlx::query(sql).execute(&pool).await.is_err(), "{sql}");
    }
    let default: String = sqlx::query_scalar(
        "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'recalc_config'::regclass \
            AND pg_get_expr(adbin, adrelid) LIKE '%interval%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(default, "'01:00:00'::interval");
}
