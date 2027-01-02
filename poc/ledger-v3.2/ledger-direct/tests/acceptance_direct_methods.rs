//! Acceptance tests for `ledger_submit_trx` per-method dispatch (design-v3.2
//! §3/§4): WAC via the SPIKE-B commutative CTEs (posts GL),
//! FIFO/LIFO at a temporary cost, a depletion beyond the stock for each,
//! STD/specific via the ledger-core path (variance leg, K=1 layers), plus the
//! wire-contract failure modes and the multi-line mixed dispatch.

mod common;

use common::*;
use serde_json::json;
use sqlx::PgPool;

/// The journal rows of a trx: event, amount, debit and credit.
async fn journal(pool: &PgPool, trx_id: i64) -> Vec<(String, i64, i64, i64)> {
    sqlx::query_as(
        "SELECT p.event_type::text, p.amount, p.debit_account, p.credit_account \
           FROM posting_line p JOIN trx_line t ON t.id = p.trx_line_id \
          WHERE t.trx_id = $1 ORDER BY p.id",
    )
    .bind(trx_id)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn direct_methods() {
    let pool = connect_pool().await;

    // ── WAC: aggregate via the commutative CTEs ────────────────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;

    let trx1 = submit(&pool, "po_receipt", 1, json!([line(f.pool_id, "po_receipt_line", 10, 100)]))
        .await
        .expect("wac receipt 1");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((10, 100, 1000)), "first receipt");

    submit(&pool, "po_receipt", 2, json!([line(f.pool_id, "po_receipt_line", 30, 50)]))
        .await
        .expect("wac receipt 2");
    // value 1000 + 1500 = 2500 over qty 40 -> banker_div = 62 (62.5 half-even).
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((40, 62, 2500)), "running average");

    // Receipt posting: amount qty*cost, receipt pair as-is.
    let (amt, deb, cred): (i64, i64, i64) = sqlx::query_as(
        "SELECT p.amount, p.debit_account, p.credit_account FROM posting_line p \
          JOIN trx_line t ON t.id = p.trx_line_id WHERE t.trx_id = $1",
    )
    .bind(trx1)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((amt, deb, cred), (1000, INV_ACCT, AP_ACCT), "receipt posting");

    // Depletion at the running average, pair swapped.
    let trx3 =
        submit(&pool, "inv_adjustment", 3, json!([line(f.pool_id, "inv_adjustment_line", -4, 0)]))
            .await
            .expect("wac deplete");
    // amount 2500*4/40 = 250; value 2500-250 = 2250; qty 36; avg 62.5 -> 62.
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((36, 62, 2250)), "post-depletion");
    let (amt, deb, cred, tl_uc): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT p.amount, p.debit_account, p.credit_account, t.unit_cost \
           FROM posting_line p JOIN trx_line t ON t.id = p.trx_line_id WHERE t.trx_id = $1",
    )
    .bind(trx3)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((amt, deb, cred), (250, ADJ_ACCT, INV_ACCT), "depletion posting swaps pair");
    assert_eq!(tl_uc, 62, "depletion records the pre-update running average");

    // The issue that empties the pool posts all the value that is left.
    submit(&pool, "inv_adjustment", 5, json!([line(f.pool_id, "inv_adjustment_line", -36, 0)]))
        .await
        .expect("wac issue of the whole pool");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((0, 62, 0)), "emptied pool");
    assert_eq!(inventory_balance(&pool).await, 0, "no value stays in the inventory account");

    // A pool without stock takes a depletion, at the last average: 3 * 62.
    submit(&pool, "inv_adjustment", 6, json!([line(f.pool_id, "inv_adjustment_line", -3, 0)]))
        .await
        .expect("wac depletion without stock");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((-3, 62, -186)), "short pool");
    assert_eq!(inventory_balance(&pool).await, -186, "the account follows the pool");
    let short: Vec<(i64, i64, i64)> =
        sqlx::query_as("SELECT pool_id, qty, value_sum FROM negative_pools")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(short, vec![(f.pool_id, -3, -186)], "the view shows the shortage");
    // A receipt that does not fill the whole shortage keeps the last average.
    submit(&pool, "po_receipt", 7, json!([line(f.pool_id, "po_receipt_line", 1, 10)]))
        .await
        .expect("wac receipt into a short pool");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((-2, 62, -176)), "pool stays short");

    // 4@1 and 6@2 hold 16. Issue 9 posts 14, and the last unit carries the other 2.
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "wac", "running_avg").await;
    for (source_id, qty, cost) in [(1, 4, 1), (2, 6, 2)] {
        submit(
            &pool,
            "po_receipt",
            source_id,
            json!([line(f.pool_id, "po_receipt_line", qty, cost)]),
        )
        .await
        .expect("wac receipt");
    }
    submit(&pool, "inv_adjustment", 3, json!([line(f.pool_id, "inv_adjustment_line", -9, 0)]))
        .await
        .expect("wac issue of 9 out of 10");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((1, 2, 2)), "last unit keeps value 2");
    submit(&pool, "inv_adjustment", 4, json!([line(f.pool_id, "inv_adjustment_line", -1, 0)]))
        .await
        .expect("wac issue of the last unit");
    assert_eq!(inventory_balance(&pool).await, 0, "no value stays in the inventory account");

    // trx_line.posted_at denorm matches trx.posted_at (recalc-d D1).
    let mismatches = count(
        &pool,
        "SELECT count(*) FROM trx_line tl JOIN trx t ON t.id = tl.trx_id \
          WHERE tl.posted_at IS DISTINCT FROM t.posted_at",
    )
    .await;
    assert_eq!(mismatches, 0, "posted_at denorm");

    // ── FIFO: receipts post their value, issues a temporary cost ─────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "fifo", "running_avg").await;

    let trx =
        submit(&pool, "po_receipt", 10, json!([line(f.pool_id, "po_receipt_line", 5, 100)]))
            .await
            .expect("fifo receipt");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((5, 100, 500)));
    assert_eq!(journal(&pool, trx).await, vec![("inventory_receipt".into(), 500, INV_ACCT, AP_ACCT)]);

    // Deplete beyond on-hand: SUCCEEDS, aggregate goes negative (flagged, not
    // rejected), average preserved, observed cost = pre-update average.
    let trx_over =
        submit(&pool, "inv_adjustment", 11, json!([line(f.pool_id, "inv_adjustment_line", -8, 0)]))
            .await
            .expect("fifo overdraw must succeed");
    assert_eq!(
        aggregate(&pool, f.pool_id).await,
        Some((-3, 100, -300)),
        "negative flagged aggregate"
    );
    let observed: i64 =
        sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE trx_id = $1")
            .bind(trx_over)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(observed, 100, "observed cost = running average");
    assert_eq!(
        journal(&pool, trx_over).await,
        vec![("inventory_depletion".into(), 800, ADJ_ACCT, INV_ACCT)],
        "8 at the temporary cost 100"
    );
    assert_eq!(inventory_balance(&pool).await, -300, "the account follows the pool");

    // Zero-crossing replenishment (§3.6): -300 value catches up through the
    // receipt; the average re-derives from the corrected book value.
    submit(&pool, "po_receipt", 12, json!([line(f.pool_id, "po_receipt_line", 10, 200)]))
        .await
        .expect("fifo zero-crossing receipt");
    // qty -3 + 10 = 7; value -300 + 2000 = 1700; banker_div(1700, 7) = 243.
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((7, 243, 1700)), "zero-crossing math");

    // Depletion of a never-received pool upserts a negative aggregate.
    let f2 = seed_pool(&pool, 2, 2, 2, "fifo", "running_avg").await;
    let trx_ghost =
        submit(&pool, "inv_adjustment", 13, json!([line(f2.pool_id, "inv_adjustment_line", -5, 0)]))
            .await
            .expect("fifo depletion of empty pool must succeed");
    assert_eq!(aggregate(&pool, f2.pool_id).await, Some((-5, 0, 0)), "ghost depletion aggregate");
    let observed: i64 = sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE trx_id = $1")
        .bind(trx_ghost)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(observed, 0, "no basis to observe — cost 0, recalc assigns authoritative");

    // ── LIFO standard-basis observed cost ───────────────────────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "lifo", "standard").await;
    set_standard_cost(&pool, &f, 70).await;
    submit(&pool, "po_receipt", 20, json!([line(f.pool_id, "po_receipt_line", 5, 100)]))
        .await
        .expect("lifo receipt");
    let trx_std =
        submit(&pool, "inv_adjustment", 21, json!([line(f.pool_id, "inv_adjustment_line", -2, 0)]))
            .await
            .expect("lifo standard-basis deplete");
    let observed: i64 = sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE trx_id = $1")
        .bind(trx_std)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(observed, 70, "standard-basis observed cost");
    // value_sum depletes at the standard basis: 500 - 2*70 = 360.
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((3, 120, 360)), "std-basis value math");
    assert_eq!(
        journal(&pool, trx_std).await,
        vec![("inventory_depletion".into(), 140, ADJ_ACCT, INV_ACCT)]
    );

    // Missing standard_cost on a standard-basis depletion fails loud.
    let f3 = seed_pool(&pool, 3, 3, 3, "fifo", "standard").await;
    let err = submit(
        &pool,
        "inv_adjustment",
        22,
        json!([line(f3.pool_id, "inv_adjustment_line", -1, 0)]),
    )
    .await
    .expect_err("standard-basis depletion without standard_cost must raise");
    assert_eq!(sqlstate(&err), "22000", "MissingStandardCost SQLSTATE");

    // Standard-basis depletion as a pool's FIRST event (missing-row upsert):
    // the recorded cost and the value_sum decrement are the same standard —
    // the aggregate initializes at (-qty, standard, -qty × standard).
    let f4 = seed_pool(&pool, 4, 4, 4, "fifo", "standard").await;
    set_standard_cost(&pool, &f4, 80).await;
    let trx_first =
        submit(&pool, "inv_adjustment", 23, json!([line(f4.pool_id, "inv_adjustment_line", -3, 0)]))
            .await
            .expect("standard-basis first-event depletion");
    assert_eq!(
        aggregate(&pool, f4.pool_id).await,
        Some((-3, 80, -240)),
        "missing-row arm decrements at the standard and keeps it as the average"
    );
    let observed: i64 = sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE trx_id = $1")
        .bind(trx_first)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(observed, 80, "recorded cost equals the decrement basis");

    // Running-average basis, no stock ever: there is no average, so the
    // standard cost stands in, also for the next issue while still short.
    let f5 = seed_pool(&pool, 5, 5, 5, "fifo", "running_avg").await;
    set_standard_cost(&pool, &f5, 60).await;
    for (source_id, qty) in [(24, -2), (25, -1)] {
        let trx =
            submit(&pool, "inv_adjustment", source_id, json!([line(5, "inv_adjustment_line", qty, 0)]))
                .await
                .expect("running-average issue with no stock history");
        assert_eq!(observed_cost(&pool, trx).await, 60, "standard stands in for the average");
    }
    assert_eq!(aggregate(&pool, f5.pool_id).await, Some((-3, 60, -180)));

    // ── Last-purchase basis ────────────────────────────────────────────
    let f6 = seed_pool(&pool, 6, 6, 6, "fifo", "last_purchase").await;
    // No purchase yet: the running average, here from a work order output.
    submit(&pool, "wo_completion", 26, json!([line(6, "wo_output", 10, 40)])).await.expect("output");
    let trx = submit(&pool, "inv_adjustment", 27, json!([line(6, "inv_adjustment_line", -1, 0)]))
        .await
        .expect("issue before any purchase");
    assert_eq!(observed_cost(&pool, trx).await, 40, "no purchase: running average");
    // The latest purchase by business date wins, not the latest one entered,
    // and a later non-purchase receipt does not count.
    receipt_at(&pool, f6.pool_id, 28, T13, 5, 90).await;
    receipt_at(&pool, f6.pool_id, 29, T10, 5, 20).await;
    submit_at(&pool, "wo_completion", 30, T14, json!([line(6, "wo_output", 5, 500)])).await;
    let trx = submit(&pool, "inv_adjustment", 31, json!([line(6, "inv_adjustment_line", -50, 0)]))
        .await
        .expect("issue past on-hand at last purchase");
    assert_eq!(observed_cost(&pool, trx).await, 90, "latest purchase cost");
    // A purchase in the same submission counts.
    let trx = submit(
        &pool,
        "manual_adjustment",
        32,
        json!([line(6, "po_receipt_line", 1, 95), line(6, "inv_adjustment_line", -1, 0)]),
    )
    .await;
    assert!(trx.is_ok(), "mixed submission: {trx:?}");

    // Negative standard costs are unrepresentable (0019 CHECK), so the
    // depletion CTE's cost clamp can never diverge from the recorded line.
    let err = sqlx::query(
        "INSERT INTO standard_cost (sku_id, location_id, unit_cost) VALUES (99, 99, -1)",
    )
    .execute(&pool)
    .await
    .expect_err("negative standard cost must be rejected");
    assert_eq!(sqlstate(&err), "23514", "standard_cost_unit_cost_nonneg CHECK");

    // ── STD: main leg at standard + variance leg (ledger-core path) ────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "std", "running_avg").await;
    set_standard_cost(&pool, &f, 50).await;

    let trx_std = submit(&pool, "po_receipt", 30, json!([line(f.pool_id, "po_receipt_line", 10, 60)]))
        .await
        .expect("std receipt");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((10, 50, 500)), "aggregate mirrors std");
    let postings: Vec<(String, i64, i64, i64)> = sqlx::query_as(
        "SELECT p.event_type::text, p.amount, p.debit_account, p.credit_account \
           FROM posting_line p JOIN trx_line t ON t.id = p.trx_line_id \
          WHERE t.trx_id = $1 ORDER BY p.id",
    )
    .bind(trx_std)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        postings,
        vec![
            ("inventory_receipt".into(), 500, INV_ACCT, AP_ACCT),
            ("variance".into(), 100, VAR_ACCT, AP_ACCT), // unfavorable 10*(60-50)
        ],
        "std receipt legs"
    );

    // Favorable variance flips direction.
    let trx_fav = submit(&pool, "po_receipt", 31, json!([line(f.pool_id, "po_receipt_line", 10, 40)]))
        .await
        .expect("std favorable receipt");
    let (deb, cred): (i64, i64) = sqlx::query_as(
        "SELECT p.debit_account, p.credit_account FROM posting_line p \
           JOIN trx_line t ON t.id = p.trx_line_id \
          WHERE t.trx_id = $1 AND p.event_type = 'variance'",
    )
    .bind(trx_fav)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((deb, cred), (AP_ACCT, VAR_ACCT), "favorable variance flips");

    // Depletion at standard, also beyond the stock.
    submit(&pool, "inv_adjustment", 32, json!([line(f.pool_id, "inv_adjustment_line", -4, 0)]))
        .await
        .expect("std deplete");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((16, 50, 800)), "std deplete");
    submit(&pool, "inv_adjustment", 33, json!([line(f.pool_id, "inv_adjustment_line", -100, 0)]))
        .await
        .expect("std depletion beyond the stock");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((-84, 50, -4200)), "short std pool");

    // Variance needed but variance_acct NULL fails loud.
    sqlx::query("UPDATE posting_account_map SET variance_acct = NULL WHERE sku_id = $1")
        .bind(f.sku_id)
        .execute(&pool)
        .await
        .unwrap();
    let err = submit(&pool, "po_receipt", 34, json!([line(f.pool_id, "po_receipt_line", 1, 60)]))
        .await
        .expect_err("variance without variance_acct must raise");
    assert_eq!(sqlstate(&err), "22000", "MissingVarianceAccount SQLSTATE");

    // ── specific: K=1 layer lifecycle (ledger-core path) ────────────────
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "specific", "running_avg").await;

    let trx_r = submit(&pool, "po_receipt", 40, json!([line(f.pool_id, "po_receipt_line", 1, 777)]))
        .await
        .expect("specific receipt");
    let receipt_tl: i64 = sqlx::query_scalar("SELECT id FROM trx_line WHERE trx_id = $1")
        .bind(trx_r)
        .fetch_one(&pool)
        .await
        .unwrap();
    let layer: (i64, i64) = sqlx::query_as(
        "SELECT layer_id, unit_cost FROM pool_state WHERE pool_id = $1 AND layer_id > 0",
    )
    .bind(f.pool_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(layer, (receipt_tl, 777), "layer_id = receipt trx_line.id");

    // K=1: second receipt while stocked raises.
    let err = submit(&pool, "po_receipt", 41, json!([line(f.pool_id, "po_receipt_line", 1, 800)]))
        .await
        .expect_err("second specific receipt must raise");
    assert_eq!(sqlstate(&err), "23000", "SpecificPoolOccupied SQLSTATE");

    // Depletion consumes the layer and links it.
    let trx_d =
        submit(&pool, "inv_adjustment", 42, json!([line(f.pool_id, "inv_adjustment_line", -1, 0)]))
            .await
            .expect("specific deplete");
    let (uc, src): (i64, Option<i64>) =
        sqlx::query_as("SELECT unit_cost, source_trx_line_id FROM trx_line WHERE trx_id = $1")
            .bind(trx_d)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((uc, src), (777, Some(receipt_tl)), "specific depletion links its layer");
    assert_eq!(
        count(&pool, "SELECT count(*) FROM pool_state WHERE layer_id > 0").await,
        0,
        "layer deleted on consumption"
    );

    // ── wire-contract failure modes ─────────────────────────────────────
    reset_state(&pool).await;
    seed_fixture(&pool, "wac", "running_avg").await;

    // Unknown pool.
    let err = submit(&pool, "po_receipt", 50, json!([line(999, "po_receipt_line", 1, 10)]))
        .await
        .expect_err("unknown pool must raise");
    assert_eq!(sqlstate(&err), "42704", "UnknownPool SQLSTATE");

    // Missing posting_account_map fails loud EVEN for an alt-C fifo append
    // (recalc needs the config later — §4 fail-loud at submit time).
    for stmt in [
        "INSERT INTO sku (id, code, name, stock_unit) VALUES (9, 'SKU-9', 'no-map sku', 'each')",
        "INSERT INTO location (id, code, name) VALUES (9, 'LOC-9', 'no-map loc')",
        "INSERT INTO pool (id, sku_id, location_id, method) VALUES (9, 9, 9, 'fifo')",
    ] {
        sqlx::query(stmt).execute(&pool).await.unwrap();
    }
    let err = submit(&pool, "po_receipt", 51, json!([line(9, "po_receipt_line", 1, 10)]))
        .await
        .expect_err("missing posting_account_map must raise");
    assert_eq!(sqlstate(&err), "22000", "MissingPostingAccounts SQLSTATE");

    // ── multi-line mixed submission: one trx, per-method dispatch ──────
    reset_state(&pool).await;
    let f_std = seed_pool(&pool, 1, 1, 1, "std", "running_avg").await;
    let f_wac = seed_pool(&pool, 2, 2, 2, "wac", "running_avg").await;
    let f_fifo = seed_pool(&pool, 3, 3, 3, "fifo", "running_avg").await;
    set_standard_cost(&pool, &f_std, 50).await;

    let trx_id = submit(
        &pool,
        "po_receipt",
        60,
        json!([
            line(f_fifo.pool_id, "po_receipt_line", 7, 30),
            line(f_std.pool_id, "po_receipt_line", 10, 60),
            line(f_wac.pool_id, "po_receipt_line", 4, 25),
        ]),
    )
    .await
    .expect("mixed multi-line submission");

    assert_eq!(count(&pool, "SELECT count(*) FROM trx").await, 1, "one trx");
    assert_eq!(
        count(&pool, &format!("SELECT count(*) FROM trx_line WHERE trx_id = {trx_id}")).await,
        3,
        "three lines share the trx"
    );
    assert_eq!(aggregate(&pool, f_std.pool_id).await, Some((10, 50, 500)));
    assert_eq!(aggregate(&pool, f_wac.pool_id).await, Some((4, 25, 100)));
    assert_eq!(aggregate(&pool, f_fifo.pool_id).await, Some((7, 30, 210)));
    // GL: std main + std variance + wac receipt + fifo receipt.
    assert_eq!(count(&pool, "SELECT count(*) FROM posting_line").await, 4, "mixed GL legs");

    // Same-pool line order is preserved: receipt then deplete in one call.
    let trx_seq = submit(
        &pool,
        "inv_adjustment",
        61,
        json!([
            line(f_wac.pool_id, "inv_adjustment_line", 6, 75),
            line(f_wac.pool_id, "inv_adjustment_line", -5, 0),
        ]),
    )
    .await
    .expect("same-pool receipt-then-deplete");
    // 4@25 + 6@75 = 550/10 = 55; deplete 5 at 55 -> qty 5, value 275.
    assert_eq!(aggregate(&pool, f_wac.pool_id).await, Some((5, 55, 275)), "in-order same-pool");
    let n_lines =
        count(&pool, &format!("SELECT count(*) FROM trx_line WHERE trx_id = {trx_seq}")).await;
    assert_eq!(n_lines, 2);

    // Zero-qty lines are no-ops.
    let trx_zero = submit(
        &pool,
        "inv_adjustment",
        62,
        json!([
            line(f_wac.pool_id, "inv_adjustment_line", 0, 10),
            line(f_wac.pool_id, "inv_adjustment_line", 2, 10),
        ]),
    )
    .await
    .expect("zero-qty line skipped");
    assert_eq!(
        count(&pool, &format!("SELECT count(*) FROM trx_line WHERE trx_id = {trx_zero}")).await,
        1,
        "only the non-zero line lands"
    );

    println!("acceptance_direct_methods: all assertions passed");
}

/// The cost recorded on a one-line submission's trx_line.
async fn observed_cost(pool: &sqlx::PgPool, trx_id: i64) -> i64 {
    sqlx::query_scalar("SELECT unit_cost FROM trx_line WHERE trx_id = $1")
        .bind(trx_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Several lines on one core-dispatched pool in one submission.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn repeated_pool_lines_in_one_submission() {
    let pool = connect_pool().await;
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "std", "running_avg").await;
    set_standard_cost(&pool, &f, 100).await;
    submit(
        &pool,
        "inv_adjustment",
        1,
        json!([
            line(f.pool_id, "inv_adjustment_line", 5, 100),
            line(f.pool_id, "inv_adjustment_line", -3, 0)
        ]),
    )
    .await
    .expect("two lines on one STD pool");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((2, 100, 200)));
    assert_eq!(count(&pool, "SELECT count(*) FROM trx_line").await, 2);

    // Specific: swap the stocked unit for another one.
    reset_state(&pool).await;
    let f = seed_fixture(&pool, "specific", "running_avg").await;
    submit(&pool, "po_receipt", 1, json!([line(f.pool_id, "po_receipt_line", 1, 777)]))
        .await
        .expect("receipt");
    submit(
        &pool,
        "inv_adjustment",
        2,
        json!([
            line(f.pool_id, "inv_adjustment_line", -1, 0),
            line(f.pool_id, "inv_adjustment_line", 1, 800)
        ]),
    )
    .await
    .expect("deplete then receive on one specific pool");
    assert_eq!(aggregate(&pool, f.pool_id).await, Some((1, 800, 800)));
}

/// Each line type posts to its own pair of `posting_account_map`, in a planned
/// method, in a method with its own statement, and in a correction of the engine.
#[tokio::test]
#[ignore = "needs running poc_v3_2 with ledger_direct installed"]
async fn each_line_type_posts_to_its_own_accounts() {
    let pool = connect_pool().await;
    let lines = || {
        json!([
            line(1, "po_receipt_line", 10, 12),
            line(1, "wo_output", 10, 10),
            line(1, "wo_backflush", -1, 0),
            line(1, "wo_scrap", -1, 0),
            line(1, "inv_adjustment_line", -1, 0),
            line(1, "transfer_shipment_line", -1, 0),
        ])
    };
    // (line type, debit, credit) of the lines above, in their order.
    let pairs: Vec<(String, i64, i64)> = [
        ("po_receipt_line", 1001, 1002),
        ("wo_output", 1005, 1006),
        ("wo_backflush", 1006, 1005),
        ("wo_scrap", 1008, 1007),
        ("inv_adjustment_line", 1010, 1009),
        ("transfer_shipment_line", 1004, 1003),
    ]
    .map(|(line_type, debit, credit)| (line_type.to_string(), debit, credit))
    .to_vec();

    for method in ["std", "wac", "fifo"] {
        reset_state(&pool).await;
        let f = seed_fixture(&pool, method, "running_avg").await;
        sqlx::query(
            "INSERT INTO account (id, code, name, type) \
             SELECT g, 'A' || g, 'A' || g, 'expense' FROM generate_series(1001, 1013) g",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE posting_account_map SET (receipt_debit, receipt_credit, transfer_debit, \
                    transfer_credit, build_debit, build_credit, scrap_debit, scrap_credit, \
                    adjustment_debit, adjustment_credit, revaluation_debit, revaluation_credit, \
                    variance_acct) = (1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, \
                    1010, 1011, 1012, 1013)",
        )
        .execute(&pool)
        .await
        .unwrap();
        if method == "std" {
            set_standard_cost(&pool, &f, 10).await;
            change_standard_cost(&pool, f.sku_id, f.loc_id, 11, T14).await.expect("new cost");
        }
        submit(&pool, "manual_adjustment", 1, lines()).await.expect("all line types");

        let posted = |event: &'static str| {
            let pool = pool.clone();
            async move {
                sqlx::query_as::<_, (String, i64, i64)>(
                    "SELECT COALESCE(s.line_type, t.line_type)::text, p.debit_account, \
                            p.credit_account \
                       FROM posting_line p JOIN trx_line t ON t.id = p.trx_line_id \
                       LEFT JOIN trx_line s ON s.id = t.source_trx_line_id \
                      WHERE p.event_type::text LIKE $1 ORDER BY COALESCE(s.id, t.id)",
                )
                .bind(event)
                .fetch_all(&pool)
                .await
                .unwrap()
            }
        };
        assert_eq!(posted("inventory_%").await, pairs, "{method}");

        if method == "std" {
            assert_eq!(posted("variance").await, [("po_receipt_line".to_string(), 1013, 1002)]);
            let revalued: Vec<(i64, i64)> =
                posted("revaluation").await.into_iter().map(|(_, d, c)| (d, c)).collect();
            assert_eq!(revalued, [[(1011, 1012); 2].as_slice(), &[(1012, 1011); 4]].concat());
            continue;
        }
        // An earlier receipt at a high cost makes every issue more expensive.
        receipt_at(&pool, f.pool_id, 2, T09, 100, 90).await;
        settle_pool(&pool, f.pool_id).await;
        assert_eq!(posted("cost_adjustment").await, pairs[2..], "{method} corrections");
    }
}
