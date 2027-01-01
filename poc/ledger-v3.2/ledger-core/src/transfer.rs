//! Circles of transfers (design-v3.2 §5.1d).
//!
//! A transfer receipt takes its cost from its shipment. The cost of a shipment
//! depends on receipts of its own pool. If a receipt then depends on itself, no
//! order of calculation gives a final cost. The recalc engine looks for such a
//! circle before it publishes costs.
//!
//! A shipment depends on every receipt up to the end of its range. With the
//! moving weighted average, FIFO and LIFO, its range is the shipment itself. If
//! the stock is too small, it also depends on the later receipts that fill the
//! shortage. So a circle needs a shared range or a shortage.

use std::collections::{HashMap, HashSet};

/// One physical entry of a pool that takes part in transfers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferEntry<'a> {
    pub trx_line_id: i64,
    pub pool_id: i64,
    /// Signed: positive = receipt, negative = issue.
    pub qty: i64,
    /// As `AverageEvent::range`.
    pub range: Option<&'a str>,
    /// Set on a transfer receipt.
    pub shipment_line_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferCircle {
    /// The transfer receipts of the circle, ascending.
    pub receipt_line_ids: Vec<i64>,
    /// The pools of the circle, ascending.
    pub pool_ids: Vec<i64>,
}

#[derive(Default)]
struct Flow {
    /// Per receipt: its id, its shipment, and the stock plus all receipts so far.
    receipts: Vec<(i64, Option<i64>, i128)>,
    issued: i128,
}

/// A circle that the cost of `pool_id` depends on. `entries` MUST arrive in
/// business order `(posted_at, id)`. `opening` holds the quantity of each pool
/// before the first entry. A shipment that is not in `entries` has a final cost.
pub fn find_transfer_circle(
    pool_id: i64,
    opening: &HashMap<i64, i64>,
    entries: &[TransferEntry<'_>],
) -> Option<TransferCircle> {
    let mut by_pool: HashMap<i64, Vec<TransferEntry>> = HashMap::new();
    for e in entries {
        by_pool.entry(e.pool_id).or_default().push(*e);
    }

    // For each issue: how many receipts of its pool its cost depends on.
    let mut flows: HashMap<i64, Flow> = HashMap::new();
    let mut depends_on: HashMap<i64, (i64, usize)> = HashMap::new();
    for (&pool, entries) in &by_pool {
        let mut flow = Flow::default();
        let mut received = opening.get(&pool).copied().unwrap_or(0) as i128;
        let mut issues: Vec<(i64, i128, usize)> = Vec::new();
        for range in entries.chunk_by(|a, b| a.range.is_some() && a.range == b.range) {
            for e in range.iter().filter(|e| e.qty > 0) {
                received += e.qty as i128;
                flow.receipts.push((e.trx_line_id, e.shipment_line_id, received));
            }
            for e in range.iter().filter(|e| e.qty < 0) {
                flow.issued -= e.qty as i128;
                issues.push((e.trx_line_id, flow.issued, flow.receipts.len()));
            }
        }
        for (id, issued, own_range) in issues {
            let needed = flow.receipts.partition_point(|r| r.2 < issued) + 1;
            let needed = if issued <= opening.get(&pool).copied().unwrap_or(0) as i128 {
                0
            } else {
                needed.min(flow.receipts.len())
            };
            depends_on.insert(id, (pool, own_range.max(needed)));
        }
        flows.insert(pool, flow);
    }

    // Node (pool, n) is the first n receipts of a pool. It depends on
    // (pool, n - 1), and on the node of the shipment of receipt n.
    let start = (pool_id, flows.get(&pool_id)?.receipts.len());
    let mut done: HashSet<(i64, usize)> = HashSet::new();
    let mut on_path: HashMap<(i64, usize), usize> = HashMap::new();
    let mut path: Vec<((i64, usize), u8)> = Vec::new();
    if start.1 > 0 {
        on_path.insert(start, 0);
        path.push((start, 0));
    }
    while let Some((node, step)) = path.last_mut() {
        let (pool, n) = *node;
        let next = match *step {
            0 => flows[&pool].receipts[n - 1].1.and_then(|s| depends_on.get(&s).copied()),
            1 => Some((pool, n - 1)),
            _ => {
                let node = *node;
                done.insert(node);
                on_path.remove(&node);
                path.pop();
                continue;
            }
        };
        *step += 1;
        let Some(next) = next.filter(|next| next.1 > 0 && !done.contains(next)) else { continue };
        if let Some(&from) = on_path.get(&next) {
            // A node has taken its transfer step while `step` is 1.
            let mut circle = TransferCircle { receipt_line_ids: vec![], pool_ids: vec![] };
            for &((pool, n), step) in &path[from..] {
                circle.pool_ids.push(pool);
                if step == 1 {
                    circle.receipt_line_ids.push(flows[&pool].receipts[n - 1].0);
                }
            }
            circle.pool_ids.sort_unstable();
            circle.pool_ids.dedup();
            circle.receipt_line_ids.sort_unstable();
            return Some(circle);
        }
        on_path.insert(next, path.len());
        path.push((next, 0));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: i64, pool: i64, qty: i64, shipment: i64) -> TransferEntry<'static> {
        TransferEntry {
            trx_line_id: id,
            pool_id: pool,
            qty,
            range: None,
            shipment_line_id: (shipment != 0).then_some(shipment),
        }
    }

    fn ranged(range: &'static str, entries: &[TransferEntry<'static>]) -> Vec<TransferEntry<'static>> {
        entries.iter().map(|e| TransferEntry { range: Some(range), ..*e }).collect()
    }

    fn find(pool: i64, entries: &[TransferEntry]) -> Option<TransferCircle> {
        find_transfer_circle(pool, &HashMap::new(), entries)
    }

    /// 1 ships to 2, and 2 ships a part back.
    fn there_and_back() -> Vec<TransferEntry<'static>> {
        vec![
            entry(1, 1, 10, 0),
            entry(2, 1, -4, 0),
            entry(3, 2, 4, 2),
            entry(4, 2, -1, 0),
            entry(5, 1, 1, 4),
        ]
    }

    #[test]
    fn a_return_is_a_circle_only_in_a_shared_range() {
        let circle =
            Some(TransferCircle { receipt_line_ids: vec![3, 5], pool_ids: vec![1, 2] });
        let entries = there_and_back();
        assert_eq!(find(1, &entries), None, "moving");
        let month = ranged("a", &entries);
        assert_eq!(find(1, &month), circle);
        assert_eq!(find(2, &month), circle);
        // The return arrives in the next range.
        let mut next = ranged("a", &entries[..4]);
        next.extend(ranged("b", &entries[4..]));
        assert_eq!(find(1, &next), None);
    }

    /// Pool 1 ships before it has stock, and only the return fills the shortage.
    #[test]
    fn a_shortage_that_its_own_goods_fill_is_a_circle() {
        let mut entries = there_and_back();
        entries.remove(0);
        assert_eq!(
            find(1, &entries),
            Some(TransferCircle { receipt_line_ids: vec![3, 5], pool_ids: vec![1, 2] })
        );
        // The stock at the start, or a receipt before the return, covers it.
        assert_eq!(find_transfer_circle(1, &HashMap::from([(1, 4)]), &entries), None);
        entries.insert(3, entry(9, 1, 4, 0));
        assert_eq!(find(1, &entries), None);
    }

    /// A pool after the circle depends on it. A pool before it does not.
    #[test]
    fn pools_before_the_circle_are_free() {
        let mut entries = vec![entry(10, 3, 9, 0), entry(11, 3, -9, 0), entry(12, 1, 9, 11)];
        entries.extend(there_and_back());
        entries.extend([entry(20, 2, -1, 0), entry(21, 4, 1, 20)]);
        let entries = ranged("a", &entries);
        assert_eq!(find(3, &entries), None);
        assert_eq!(find(4, &entries).unwrap().pool_ids, vec![1, 2]);
        assert_eq!(find(7, &entries), None, "no entries");
    }

    /// Compare with a plain search over receipts, for every small set of flows.
    #[test]
    fn every_small_set_of_flows_agrees_with_a_plain_search() {
        // Each step is a purchase, an issue, or a transfer of one unit that
        // arrives at once, in range a or b.
        let mut circles = 0;
        for code in 0..8usize.pow(5) {
            for split in [0, 2, 5, 9] {
                let mut rest = code;
                let mut entries: Vec<TransferEntry> = Vec::new();
                for i in 0..5usize {
                    let id = i as i64 * 2 + 1;
                    let (from, to) = [(0, 1), (0, 2), (1, 2), (2, 1), (1, 3), (3, 2), (1, 0), (2, 3)]
                        [rest % 8];
                    rest /= 8;
                    let range = match split {
                        9 => None,
                        _ if i < split => Some("a"),
                        _ => Some("b"),
                    };
                    if from > 0 {
                        entries.push(TransferEntry { range, ..entry(id, from, -1, 0) });
                    }
                    if to > 0 {
                        let shipment = if from > 0 { id } else { 0 };
                        entries.push(TransferEntry { range, ..entry(id + 1, to, 1, shipment) });
                    }
                }
                for pool in 1..=3 {
                    let found = find(pool, &entries);
                    assert_eq!(found.is_some(), plain(pool, &entries), "{pool} {entries:?}");
                    circles += usize::from(found.is_some());
                }
            }
        }
        assert!(circles > 1000);
    }

    /// Follow every dependency path between receipts.
    fn plain(pool: i64, entries: &[TransferEntry]) -> bool {
        fn supports(shipment: &TransferEntry, entries: &[TransferEntry]) -> Vec<i64> {
            let pool: Vec<&TransferEntry> =
                entries.iter().filter(|e| e.pool_id == shipment.pool_id).collect();
            let at = pool.iter().position(|e| e.trx_line_id == shipment.trx_line_id).unwrap();
            let demand: i64 = pool[..=at].iter().filter(|e| e.qty < 0).map(|e| -e.qty).sum();
            let mut supply = 0;
            let mut out = Vec::new();
            for (i, e) in pool.iter().enumerate().filter(|(_, e)| e.qty > 0) {
                let same_range = shipment.range.is_some() && e.range == shipment.range;
                if i < at || same_range || supply < demand {
                    out.push(e.trx_line_id);
                }
                supply += e.qty;
            }
            out
        }
        fn walk(receipt: i64, path: &mut Vec<i64>, entries: &[TransferEntry]) -> bool {
            if path.contains(&receipt) {
                return true;
            }
            let e = entries.iter().find(|e| e.trx_line_id == receipt).unwrap();
            let Some(s) = e.shipment_line_id else { return false };
            let shipment = entries.iter().find(|e| e.trx_line_id == s).unwrap();
            path.push(receipt);
            let hit = supports(shipment, entries).into_iter().any(|r| walk(r, path, entries));
            path.pop();
            hit
        }
        entries
            .iter()
            .filter(|e| e.pool_id == pool && e.qty > 0)
            .any(|e| walk(e.trx_line_id, &mut Vec::new(), entries))
    }
}
