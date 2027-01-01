//! §9.1 unit tests for plan_apply strict mode (WAC / STD / specific), plus the
//! FIFO/LIFO MethodMismatch stubs.

use chrono::{DateTime, TimeZone, Utc};
use ledger_core::{
    plan_apply, LedgerError, LineType, PoolMethod, PoolStateMutation, PoolStateRow,
    PostingAccounts, PostingEventType, Snapshot, StandardCost, TrxLineRequest,
};

fn ts() -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000, 0).unwrap()
}

/// Posting accounts hydrated for every test pool (§3.7). PoReceiptLine -> receipt
/// (debit inventory 100, credit contra 200); the STD variance leg flips between
/// the contra (200) and variance (300). InvAdjustmentLine depletions use the
/// adjustment pair swapped (debit 400, credit 100).
fn posting_accounts() -> PostingAccounts {
    PostingAccounts {
        receipt: (100, 200),
        transfer: (100, 400),
        build: (100, 500),
        scrap: (100, 700),
        adjustment: (100, 400),
        revaluation: (100, 900),
        variance: Some(300),
    }
}

fn pool(s: &mut Snapshot, id: i64, m: PoolMethod) {
    s.method_of.insert(id, m);
    s.sku_location_of.insert(id, (id * 10, id * 10 + 1));
    s.posting_accounts_of.insert(id, posting_accounts());
}

fn seed_aggregate(s: &mut Snapshot, id: i64, qty: i64, unit_cost: i64) {
    s.pools
        .entry(id)
        .or_default()
        .push(PoolStateRow { layer_id: 0, qty, unit_cost, value_sum: qty * unit_cost });
}

fn receipt(pool_id: i64, qty: i64, cost: i64) -> TrxLineRequest {
    TrxLineRequest {
        pool_id,
        line_type: LineType::PoReceiptLine,
        source_id: Some(1),
        qty,
        value: qty * cost,
        shipment_line_id: None,
    }
}

fn deplete(pool_id: i64, qty: i64) -> TrxLineRequest {
    TrxLineRequest {
        pool_id,
        line_type: LineType::InvAdjustmentLine,
        source_id: Some(2),
        qty: -qty,
        value: 0,
        shipment_line_id: None,
    }
}

fn only_aggregate_mutations(r: &ledger_core::PlanResult) -> bool {
    r.pool_state_mutations
        .iter()
        .all(|m| matches!(m, PoolStateMutation::UpsertAggregate { .. }))
}

// ---- WAC ----

#[test]
fn wac_single_receipt_sets_aggregate() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    let r = plan_apply(&mut s, &[receipt(1, 10, 100)], ts()).unwrap();
    assert_eq!(r.trx_lines.len(), 1);
    assert_eq!(r.trx_lines[0].unit_cost, 100);
    assert_eq!(r.trx_lines[0].source_trx_line_id, None);
    assert_eq!(
        r.pool_state_mutations,
        // value_sum = 10*100 = 1000; unit_cost = 1000/10 = 100.
        vec![PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 10, unit_cost: 100, value_sum: 1000 }]
    );
    assert_eq!(r.posting_lines[0].event_type, PostingEventType::InventoryReceipt);
    assert_eq!(r.posting_lines[0].amount, 1000);
}

#[test]
fn wac_mixed_cost_receipts_average_with_banker_rounding() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    // 3 @ 100 then 1 @ 150 -> (300 + 150) / 4 = 112.5 -> 112 (round-half-to-even).
    let r = plan_apply(&mut s, &[receipt(1, 3, 100), receipt(1, 1, 150)], ts()).unwrap();
    let last = r.pool_state_mutations.last().unwrap();
    // value_sum = 3*100 + 1*150 = 450; unit_cost = 450/4 = 112.5 -> 112 (banker).
    assert_eq!(
        *last,
        PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 4, unit_cost: 112, value_sum: 450 }
    );
}

#[test]
fn wac_depletion_uses_running_average_unchanged_cost() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    seed_aggregate(&mut s, 1, 20, 150);
    let r = plan_apply(&mut s, &[deplete(1, 5)], ts()).unwrap();
    assert_eq!(r.trx_lines[0].qty, -5);
    assert_eq!(r.trx_lines[0].unit_cost, 150);
    assert_eq!(r.trx_lines[0].source_trx_line_id, None);
    assert_eq!(
        r.pool_state_mutations,
        // seed value_sum 20*150=3000; deplete 5 at avg 150 removes 750 -> 2250; 2250/15 = 150.
        vec![PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 15, unit_cost: 150, value_sum: 2250 }]
    );
    assert_eq!(r.posting_lines[0].amount, 750);
    assert_eq!(r.posting_lines[0].event_type, PostingEventType::InventoryDepletion);
}

/// The issue that empties the pool posts all the value that is left.
#[test]
fn wac_issue_that_empties_the_pool_takes_all_its_value() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    // 2 @ 3 and 1 @ 4 hold 10, and the average 10/3 rounds to 3.
    let r = plan_apply(&mut s, &[receipt(1, 2, 3), receipt(1, 1, 4), deplete(1, 3)], ts()).unwrap();
    assert_eq!(r.trx_lines[2].unit_cost, 3);
    assert_eq!(r.posting_lines[2].amount, 10);
    assert_eq!(
        *r.pool_state_mutations.last().unwrap(),
        PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 0, unit_cost: 3, value_sum: 0 }
    );
}

/// Issues never take more than the pool holds, so the last unit stays issuable.
#[test]
fn wac_partial_issue_leaves_a_value_the_last_unit_can_carry() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    // 4 @ 1 and 6 @ 2 hold 16. Issue 9 takes 16 * 9 / 10 = 14.4, posted as 14.
    let r = plan_apply(
        &mut s,
        &[receipt(1, 4, 1), receipt(1, 6, 2), deplete(1, 9), deplete(1, 1)],
        ts(),
    )
    .unwrap();
    assert_eq!(r.posting_lines[2].amount, 14);
    assert_eq!(r.trx_lines[3].unit_cost, 2);
    assert_eq!(r.posting_lines[3].amount, 2);
}

/// Every small pool, drained by every pair of issues, posts exactly its value.
#[test]
fn wac_issues_post_exactly_the_pool_value() {
    for qty in 1..=8 {
        for value in 0..=40 {
            for first in 1..=qty {
                let mut s = Snapshot::default();
                pool(&mut s, 1, PoolMethod::Wac);
                s.pools.entry(1).or_default().push(PoolStateRow {
                    layer_id: 0,
                    qty,
                    unit_cost: ledger_core::banker_div(value as i128, qty),
                    value_sum: value,
                });
                let mut lines = vec![deplete(1, first)];
                if first < qty {
                    lines.push(deplete(1, qty - first));
                }
                let r = plan_apply(&mut s, &lines, ts()).unwrap();
                let posted: i64 = r.posting_lines.iter().map(|p| p.amount).sum();
                assert_eq!(posted, value, "qty {qty} value {value} first {first}");
                assert!(r.posting_lines.iter().all(|p| p.amount >= 0));
                assert!(r.trx_lines.iter().all(|l| l.unit_cost >= 0));
            }
        }
    }
}

#[test]
fn wac_zero_qty_receipt_is_noop_no_panic() {
    // Defensive guard (§3.1): qty=0 against an empty pool must not divide by zero.
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    let r = plan_apply(&mut s, &[receipt(1, 0, 100)], ts()).unwrap();
    assert!(r.trx_lines.is_empty());
    assert!(r.pool_state_mutations.is_empty());
}

/// The covered units take all the value, and the others a temporary cost. A pool
/// that stays short keeps its last average.
#[test]
fn wac_depletion_beyond_the_stock_posts_a_temporary_cost() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    // 3 units worth 20: the average is 7.
    let mut lines = vec![receipt(1, 2, 10), deplete(1, 2)];
    s.pools.entry(1).or_default().push(PoolStateRow { layer_id: 0, qty: 3, unit_cost: 7, value_sum: 20 });
    lines.splice(..0, [deplete(1, 5)]);
    let r = plan_apply(&mut s, &lines, ts()).unwrap();
    let posted: Vec<i64> = r.posting_lines.iter().map(|p| p.amount).collect();
    assert_eq!(posted, vec![20 + 2 * 7, 20, 2 * 7]);
    let states: Vec<_> = r
        .pool_state_mutations
        .iter()
        .map(|m| match m {
            PoolStateMutation::UpsertAggregate { qty, unit_cost, value_sum, .. } => (*qty, *unit_cost, *value_sum),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(states, vec![(-2, 7, -14), (0, 7, 6), (-2, 7, -8)]);
}

// ---- STD ----

#[test]
fn std_receipt_emits_variance_posting() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    s.standard_cost_of.insert(1, 100); // C_std = 100
    // receipt 10 @ actual 120 -> trx_line at std 100; variance = 10*(120-100)=200.
    let r = plan_apply(&mut s, &[receipt(1, 10, 120)], ts()).unwrap();
    assert_eq!(r.trx_lines[0].unit_cost, 100);
    assert_eq!(r.posting_lines.len(), 2);
    assert_eq!(r.posting_lines[0].event_type, PostingEventType::InventoryReceipt);
    assert_eq!(r.posting_lines[0].amount, 1000); // 10 * 100 std
    let var = &r.posting_lines[1];
    assert_eq!(var.event_type, PostingEventType::Variance);
    assert_eq!(var.amount, 200);
    assert_eq!(var.debit_account, 300); // variance acct debited (unfavorable)
    assert_eq!(var.credit_account, 200); // source
    assert_eq!(
        r.pool_state_mutations,
        // STD: value_sum = qty*C_std = 10*100 = 1000.
        vec![PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 10, unit_cost: 100, value_sum: 1000 }]
    );
}

#[test]
fn std_favorable_variance_flips_direction() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    s.standard_cost_of.insert(1, 100);
    // actual 90 < std 100 -> favorable; variance 10*(90-100) = -100.
    let r = plan_apply(&mut s, &[receipt(1, 10, 90)], ts()).unwrap();
    let var = &r.posting_lines[1];
    assert_eq!(var.amount, 100);
    assert_eq!(var.debit_account, 200); // source debited
    assert_eq!(var.credit_account, 300); // variance credited
}

#[test]
fn std_equal_cost_emits_no_variance_leg() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    s.standard_cost_of.insert(1, 100);
    let r = plan_apply(&mut s, &[receipt(1, 10, 100)], ts()).unwrap();
    assert_eq!(r.posting_lines.len(), 1);
}

#[test]
fn std_depletion_at_standard_cost() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    s.standard_cost_of.insert(1, 100);
    seed_aggregate(&mut s, 1, 10, 100);
    let r = plan_apply(&mut s, &[deplete(1, 4)], ts()).unwrap();
    assert_eq!(r.trx_lines[0].unit_cost, 100);
    assert_eq!(r.posting_lines.len(), 1);
    assert_eq!(r.posting_lines[0].amount, 400);
    assert_eq!(
        r.pool_state_mutations,
        // STD deplete 4 of 10: new qty 6, value_sum = 6*100 = 600.
        vec![PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 6, unit_cost: 100, value_sum: 600 }]
    );
}

/// The line keeps the standard cost of its own date, each later change gets its
/// own posting on its own date, and the pool ends at the newest standard cost.
#[test]
fn a_late_std_entry_posts_each_later_change() {
    let day = |n: i64| ts() + chrono::Duration::days(n);
    for (line, qty) in [(receipt(1, 5, 100), 15), (deplete(1, 4), 6)] {
        let mut s = Snapshot::default();
        pool(&mut s, 1, PoolMethod::Std);
        s.standard_cost_of.insert(1, 100);
        s.later_standards_of.insert(
            1,
            [(1, 130), (2, 130), (3, 110)]
                .map(|(n, unit_cost)| StandardCost { start_at: day(n), unit_cost })
                .to_vec(),
        );
        seed_aggregate(&mut s, 1, 10, 110);
        let moved = line.qty;
        let r = plan_apply(&mut s, &[line], ts()).unwrap();
        assert_eq!(r.trx_lines[0].unit_cost, 100);
        assert_eq!((r.posting_lines[0].amount, r.posting_lines[0].posted_at), (moved.abs() * 100, ts()));
        let up = if moved > 0 { (100, 900) } else { (900, 100) };
        let legs: Vec<_> = r.posting_lines[1..]
            .iter()
            .map(|p| (p.event_type, p.amount, (p.debit_account, p.credit_account), p.posted_at))
            .collect();
        let revaluation = PostingEventType::Revaluation;
        assert_eq!(
            legs,
            vec![
                (revaluation, moved.abs() * 30, up, day(1)),
                (revaluation, moved.abs() * 20, (up.1, up.0), day(3)),
            ]
        );
        assert_eq!(
            r.pool_state_mutations,
            vec![PoolStateMutation::UpsertAggregate {
                pool_id: 1,
                qty,
                unit_cost: 110,
                value_sum: qty * 110
            }]
        );
    }
}

#[test]
fn std_depletion_beyond_the_stock_keeps_the_standard_cost() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    s.standard_cost_of.insert(1, 100);
    let r = plan_apply(&mut s, &[deplete(1, 4), receipt(1, 4, 100)], ts()).unwrap();
    assert_eq!(r.posting_lines.iter().map(|p| p.amount).collect::<Vec<_>>(), vec![400, 400]);
    assert_eq!(
        r.pool_state_mutations[0],
        PoolStateMutation::UpsertAggregate { pool_id: 1, qty: -4, unit_cost: 100, value_sum: -400 }
    );
}

#[test]
fn std_missing_standard_cost_raises() {
    let mut s = Snapshot::default();
    pool(&mut s, 7, PoolMethod::Std); // sku_location = (70, 71)
    let err = plan_apply(&mut s, &[receipt(7, 5, 100)], ts()).unwrap_err();
    assert_eq!(err, LedgerError::MissingStandardCost { sku_id: 70, location_id: 71 });
}

// ---- Specific ----

#[test]
fn specific_receipt_materializes_layer() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Specific);
    let r = plan_apply(&mut s, &[receipt(1, 1, 500)], ts()).unwrap();
    assert_eq!(r.trx_lines[0].qty, 1);
    assert!(matches!(
        r.pool_state_mutations[0],
        PoolStateMutation::InsertLayer { pool_id: 1, layer_trx_line_idx: 0, qty: 1, unit_cost: 500, value_sum: 500 }
    ));
    assert!(matches!(
        r.pool_state_mutations[1],
        PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 1, .. }
    ));
}

#[test]
fn specific_depletion_consumes_layer_and_links_source() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Specific);
    // Simulate a committed receipt: layer_id = 42 (the receipt's trx_line.id).
    seed_aggregate(&mut s, 1, 1, 500);
    s.pools.get_mut(&1).unwrap().push(PoolStateRow { layer_id: 42, qty: 1, unit_cost: 500, value_sum: 500 });

    let r = plan_apply(&mut s, &[deplete(1, 1)], ts()).unwrap();
    assert_eq!(r.trx_lines[0].unit_cost, 500);
    assert_eq!(r.trx_lines[0].source_trx_line_id, Some(42));
    assert!(r
        .pool_state_mutations
        .iter()
        .any(|m| matches!(m, PoolStateMutation::DeleteLayer { pool_id: 1, layer_id: 42 })));
}

#[test]
fn specific_second_depletion_finds_no_unit() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Specific);
    seed_aggregate(&mut s, 1, 1, 500);
    s.pools.get_mut(&1).unwrap().push(PoolStateRow { layer_id: 42, qty: 1, unit_cost: 500, value_sum: 500 });
    // Two depletions in one submission: first consumes the layer, second finds none.
    let err = plan_apply(&mut s, &[deplete(1, 1), deplete(1, 1)], ts()).unwrap_err();
    assert_eq!(err, LedgerError::SpecificUnitMissing { pool_id: 1, requested: 1 });
}

#[test]
fn specific_depletion_of_another_quantity_is_rejected() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Specific);
    seed_aggregate(&mut s, 1, 5, 500);
    s.pools.get_mut(&1).unwrap().push(PoolStateRow { layer_id: 42, qty: 5, unit_cost: 500, value_sum: 2500 });
    for requested in [2, 6] {
        let err = plan_apply(&mut s, &[deplete(1, requested)], ts()).unwrap_err();
        assert_eq!(err, LedgerError::SpecificQtyMismatch { pool_id: 1, requested, layer_qty: 5 });
    }
}

/// 3 units for 1,000: no unit cost gives this value, and every method posts it.
#[test]
fn a_receipt_posts_its_exact_value() {
    let line = TrxLineRequest { value: 1000, ..receipt(1, 3, 0) };
    for method in [PoolMethod::Wac, PoolMethod::Specific, PoolMethod::Std] {
        let mut s = Snapshot::default();
        pool(&mut s, 1, method);
        s.standard_cost_of.insert(1, 300);
        let r = plan_apply(&mut s, &[line.clone()], ts()).unwrap();
        assert_eq!(r.trx_lines[0].value, Some(1000));
        let legs: Vec<i64> = r.posting_lines.iter().map(|p| p.amount).collect();
        if method == PoolMethod::Std {
            assert_eq!(legs, [900, 100]);
            continue;
        }
        assert_eq!((r.trx_lines[0].unit_cost, legs), (333, vec![1000]));
        assert!(r.pool_state_mutations.iter().all(|m| matches!(
            m,
            PoolStateMutation::UpsertAggregate { value_sum: 1000, .. }
                | PoolStateMutation::InsertLayer { value_sum: 1000, .. }
        )));
        // The issue takes all of it back.
        if method == PoolMethod::Specific {
            let layer = PoolStateRow { layer_id: 42, qty: 3, unit_cost: 333, value_sum: 1000 };
            s.pools.get_mut(&1).unwrap().push(layer);
        }
        let out = plan_apply(&mut s, &[deplete(1, 3)], ts()).unwrap();
        assert_eq!(out.posting_lines[0].amount, 1000);
        assert!(matches!(
            out.pool_state_mutations.last(),
            Some(PoolStateMutation::UpsertAggregate { qty: 0, value_sum: 0, .. })
        ));
    }
}

// ---- FIFO/LIFO strict stubs ----

#[test]
fn strict_fifo_returns_method_mismatch() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Fifo);
    let err = plan_apply(&mut s, &[receipt(1, 10, 100)], ts()).unwrap_err();
    assert!(matches!(err, LedgerError::MethodMismatch { pool_id: 1, .. }));
}

#[test]
fn strict_lifo_returns_method_mismatch() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Lifo);
    let err = plan_apply(&mut s, &[receipt(1, 10, 100)], ts()).unwrap_err();
    assert!(matches!(err, LedgerError::MethodMismatch { pool_id: 1, .. }));
}

#[test]
fn unknown_pool_raises() {
    let mut s = Snapshot::default();
    let err = plan_apply(&mut s, &[receipt(99, 1, 1)], ts()).unwrap_err();
    assert_eq!(err, LedgerError::UnknownPool(99));
}

#[test]
fn aggregate_only_for_wac_and_std() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Wac);
    pool(&mut s, 2, PoolMethod::Std);
    s.standard_cost_of.insert(2, 50);
    let r = plan_apply(&mut s, &[receipt(1, 5, 10), receipt(2, 5, 50)], ts()).unwrap();
    assert!(only_aggregate_mutations(&r));
}
