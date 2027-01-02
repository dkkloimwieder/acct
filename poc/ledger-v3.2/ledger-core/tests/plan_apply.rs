//! Unit tests of `plan_apply`: STD, specific, and the methods that it rejects.

use chrono::{DateTime, TimeZone, Utc};
use ledger_core::{
    plan_apply, LedgerError, LineType, PlanResult, PoolMethod, PoolStateMutation, PoolStateRow,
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
    for method in [PoolMethod::Specific, PoolMethod::Std] {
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
        let layer = PoolStateRow { layer_id: 42, qty: 3, unit_cost: 333, value_sum: 1000 };
        s.pools.get_mut(&1).unwrap().push(layer);
        let out = plan_apply(&mut s, &[deplete(1, 3)], ts()).unwrap();
        assert_eq!(out.posting_lines[0].amount, 1000);
        assert!(matches!(
            out.pool_state_mutations.last(),
            Some(PoolStateMutation::UpsertAggregate { qty: 0, value_sum: 0, .. })
        ));
    }
}

// ---- Dispatch ----

#[test]
fn a_method_with_its_own_statement_is_a_mismatch() {
    for method in [PoolMethod::Fifo, PoolMethod::Lifo, PoolMethod::Wac] {
        let mut s = Snapshot::default();
        pool(&mut s, 1, method);
        let err = plan_apply(&mut s, &[receipt(1, 10, 100)], ts()).unwrap_err();
        assert_eq!(err, LedgerError::MethodMismatch { pool_id: 1, method });
    }
}

#[test]
fn unknown_pool_raises() {
    let mut s = Snapshot::default();
    let err = plan_apply(&mut s, &[receipt(99, 1, 1)], ts()).unwrap_err();
    assert_eq!(err, LedgerError::UnknownPool(99));
}

#[test]
fn a_line_without_a_quantity_plans_nothing() {
    for method in [PoolMethod::Std, PoolMethod::Specific] {
        let mut s = Snapshot::default();
        pool(&mut s, 1, method);
        let r = plan_apply(&mut s, &[receipt(1, 0, 100)], ts()).unwrap();
        assert_eq!(r, PlanResult::default());
    }
}

/// Each pool keeps the aggregate of its last line, and the layer operations keep
/// their order.
#[test]
fn coalesce_keeps_the_last_aggregate_of_each_pool() {
    let mut s = Snapshot::default();
    pool(&mut s, 1, PoolMethod::Std);
    pool(&mut s, 2, PoolMethod::Specific);
    s.standard_cost_of.insert(1, 50);
    let lines = [receipt(1, 5, 50), receipt(2, 1, 9), receipt(1, 3, 50), deplete(1, 2)];
    let mut r = plan_apply(&mut s, &lines, ts()).unwrap();
    r.coalesce_aggregates();
    assert_eq!(
        r.pool_state_mutations,
        vec![
            PoolStateMutation::InsertLayer {
                pool_id: 2,
                layer_trx_line_idx: 1,
                qty: 1,
                unit_cost: 9,
                value_sum: 9
            },
            PoolStateMutation::UpsertAggregate { pool_id: 2, qty: 1, unit_cost: 9, value_sum: 9 },
            PoolStateMutation::UpsertAggregate { pool_id: 1, qty: 6, unit_cost: 50, value_sum: 300 },
        ]
    );
}
