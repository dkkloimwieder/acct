# design-v3.2: cost-ledger spec-of-record — the surviving architecture

> **Status: spec-of-record.** This describes the v3.2 costing plane **as built** on `main` through
> migration `0052` (see §2 for the migration high-water mark) and the `acct-1vur` hardening lane. It is
> the authoritative description of the costing plane; the code is the implementation of this document,
> not the other way round. Authoring work item: `acct-476a.1`.
>
> The owner approved 13 rules for average cost on 2027-01-01. See
> [`average-cost-design-proposal-2027-01-01.md`](average-cost-design-proposal-2027-01-01.md). The
> moving weighted average (§3.3, §3a, §5.1b), the period weighted average (§5.1c) and the correction of
> transfers (§5.1d) are built. The change of a standard cost (§5.1e) is built too. The owner also
> approved 10 rules for stock units and cost precision on 2027-01-01. The rules for this plane are built (§3.4).
>
> Decided inputs are consolidated **by reference** from design-v3.1 §16 (posture) / §17 (feed) / §18
> (gate verdict) / §19 (recalc risk) / §20 (alternatives) / §3.7 (wire contract), and from
> [`convergence-decisions-2026-08-07.md`](convergence-decisions-2026-08-07.md) (Q1–Q14, including the
> Q2 and Q8 resolutions). Neither is re-litigated here.

**Labels used below.** **SPIKE-A / SPIKE-B** — the two hot-path spikes design-v3.1 §18 measured at
the gate: the staging-table outbox and the single-statement direct write, both of which survived.
**D1, D3, D5, D7, D8-B, D10–D14** — design-decision IDs from the five
[`design-v3.2-recalc-{a..e}.md`](.) notes, which are part of this spec's reference set; each is
labelled at the site where it was resolved. **R-1 / R-2** — the two recalc correctness requirements: business-chronological
re-sort, and re-costing forced by backdated events. **G1 / G2** — the feed-ingestion and
valuation-staleness gauge families (§6).



## 1. Purpose and standing

**What v3.2 is.** The cost ledger for SKU × location inventory valuation: a hot path that records
physical inventory events, a recalc engine that assigns authoritative cost, a logical-decoding feed
that couples the two, and a period close that gates and freezes the result.

**Its standing.** The `acct-0at4.11.5` gate verdict — verbatim: *"Machinery not justified:
staging-table + single-statement + alt-C + logical-decoding-feed is the surviving architecture"* —
named this shape the survivor over six predecessor generations. Convergence Q1 made the costing
plane the unification target and Q11 merged the line to `main`. v3.2 is therefore the **designated
starting architecture** for the costing plane, not a PoC path under evaluation.

**What it is not.** It is not yet wired into the `acct` document layer, which retains its own plpgsql
costing plane. Whether that layer is ported onto v3.2 or rebuilt was convergence **Q2**, resolved
2026-08-07 by the dossiers `acct-476a.2` / `acct-476a.4`: **asset, not rebuild** — the document layer
is a port target, not a teardown. The seam itself is unbuilt: the two planes still coexist without
one, and the port/integration program is gated behind `acct-23kd`, with `acct-476a.3` (currency/seam
contract) and `acct-476a.5` (close-hook mapping) as its remaining spec inputs.

**Posture (Q13).** Correctness first; no fixed TPS target; baseline before complexity. One amendment
carries real weight for this document: the **Q3a drift-exposure bounds are in-scope product bounds**,
not performance targets — see §9. They bound how wrong a mid-period valuation may be, and their
numbers are filled from the gated `acct-63qs.6` baseline rather than chosen up front.

**What carries over from design-v3.1 (cite, do not restate).** The base schema (§2.1–§2.4), the
method semantics for the strict-cost methods (WAC §3.1, STD §3.3, specific-id §3.4), `ledger-core` as
the shared pure-Rust crate (§8), and the numeric / `banker_div` discipline (§3.0).

**What is superseded (do not carry forward).** The §6 shmem router/committer stack; the
RMW-under-`pool_lock` protocol with its sorted-acquisition and deadlock-ordering discipline; and the
incoherent *cost-provisional / qty-strict / order-unordered* posture the PoC shipped. All three were
dominated at the gate — by SPIKE-A, SPIKE-B, and the §16 alt-C endpoint respectively.

## 2. Schema

Forty migrations under `poc/ledger-v3.2/db/migrations/`, all applied to database `poc_v3_2`.
The sequence skips `0025`: it was reserved for the documentation-only migration that eventually landed
as `0029`, and because `sqlx` refuses a version below the highest applied one the gap is permanent and
harmless.
Migrations are content-addressed by `sqlx` and therefore **immutable once applied**: corrections ship
as new migrations, never as edits.

| # | Surface | Substance |
|---|---|---|
| `0001` | Enums | `pool_method` (fifo/lifo/wac/std/specific), `pool_provisional_basis` (running_avg/standard, plus last_purchase from `0031`), `trx_type` (7), `line_type` (9), `posting_event_type` (7), `account_type` (5), `dimension_type` (5) |
| `0002` | Reference | `sku`, `location`, `account`, `accounting_period`. Ids are application-managed `BIGINT`, not auto-allocated. `accounting_period.state ∈ {open, closing, closed}` with `UNIQUE (start_date, end_date)` |
| `0003` | Ledger core | `pool` (`UNIQUE (sku_id, location_id, identity_key)`; specific pools require a non-zero identity key), `standard_cost`, `pool_state`, `trx`, `trx_line`. **No `pool_lock` table** — writers take PG row locks directly |
| `0004` | Journal | `posting_line`, `posting_line_dimension`. Writers are the strict-cost hot paths, the recalc engine, and close-time finalize |
| `0005` | Indexes | Partial index on `account.parent_id`; `trx_line` by trx and by `source_trx_line_id`; `posting_line` by trx_line and `posted_at`; dimension lookup |
| `0006` | Account resolution | `posting_account_map` — one account set per `(sku_id, location_id)`; six operation pairs stored in receipt direction plus a nullable `variance_acct`. See §4 |
| `0007` | **D1 resolved** | `trx_line.posted_at` denormalized (`NOT NULL`) + index `(pool_id, posted_at, id)`. **D5 resolved**: no separate `(pool_id, id)` index — the composite's leading prefix serves pool-only lookups |
| `0008` | Recalc taxonomy | `cost_adjustment` labels on `trx_type` / `line_type` / `posting_event_type` + `cost_adjustment_id_seq`. **D7 resolved**: the posting event type is distinct from `variance`, keeping deferred-recalc GL movement auditably separable from hot-path purchase-price variance |
| `0009` | **D3 + idempotency state** | `cost_layer_consumption` (per-consumed-layer linkage, generation-keyed), `pool_settlement` (per-pool frontier + recost floor + generation), `cost_settlement` (per-depletion-per-generation authoritative record, append-only) |
| `0010` | `banker_div` in SQL | Round-half-to-even division, `IMMUTABLE PARALLEL SAFE`, byte-faithful to `ledger_core::numeric::banker_div`. Enables the single-statement hot path to derive running averages in-statement |
| `0011` | Staging outbox | `ledger_inbox` (`pending`/`done`/`failed` + error text) with a partial index confining the claim scan to pending rows |
| `0012` | Dirty set | `recalc_queue` — deliberately thin (`pool_id`, `enqueued_at`). The recost floor lives on `pool_settlement`; one authoritative home per fact |
| `0013` | Feed filter | `CREATE PUBLICATION ledger_feed FOR TABLE trx_line WITH (publish = 'insert')`. The **slot is not created here** — slots are cluster runtime state, not schema, and are not carried by dump/restore |
| `0014` | Gauges | Views `feed_lag` (G1), `recalc_queue_depth` (G2c), `recalc_pool_lag` (G2a/G2b) |
| `0015` | Gauge correction | `recalc_pool_lag` excludes `cost_adjustment_line` — engine output would otherwise count as forever-unsettled and permanently inflate the tip |
| `0016` | Zero-qty exemption | `trx_line` qty check relaxed to `qty <> 0 OR line_type = 'cost_adjustment_line'`, for the close sweep's pure-value line |
| `0017` | Period guards | `BEFORE INSERT` triggers on `trx_line` and `cost_settlement`. See §7 |
| `0018` | Backpressure | `recalc_backpressure_config` (single row, deletion-guarded, defaults 200/20), `recalc_backlog` (per-pool counter), `recalc_backpressure` (throttled set), `ledger_inbox` admission trigger |
| `0019` | Cost floor | `standard_cost.unit_cost >= 0` — a stored negative standard would be silently observed as 0 by the hot path's cost clamp, so it is rejected at the source |
| `0020` | Close gate config | `close_gate_config` — single row, deletion-guarded, `feed_required` default `TRUE`. Turns the close gate's feed-currency premise into an enforced leg (§7) |
| `0021` | Period integrity | `accounting_period` gains `CHECK (start_date <= end_date)` and `EXCLUDE USING gist (daterange(start_date, end_date, '[]') WITH &&)` — no `btree_gist` needed. Overlap is forbidden; **gaps are deliberately legal** |
| `0022` | Backdate floor | Reframes admission from coverage to a **monotonic closed frontier**: `max(end_date) FILTER (state = 'closed')`. Adds the `(32022, 0)` sentinel fence both guards and the closer take. See §7 |
| `0023` | Append-only | `BEFORE UPDATE OR DELETE` guards (SQLSTATE `55006`, `AppendOnly:` prefix) on `trx_line`, `posting_line`, `cost_settlement`, `cost_layer_consumption`, plus the `accounting_period` transition guard. `pool_settlement` / `pool_state` stay exempt |
| `0024` | Timezone pin | Every period-boundary cast becomes `(date_col::timestamp AT TIME ZONE 'UTC')`, so period membership no longer depends on the session's `TimeZone` |
| `0026` | Slot health | `feed_slot_health` — an **always-one-row** gauge, so slot absence is a value rather than an empty set. See §6 |
| `0027` | `posted_at` contract | Pins the columns against a future `DEFAULT now()`, validates the staging path, and states the contract in `COMMENT ON`. See §3a |
| `0028` | Reseed + escalation | `ledger_feed_reseed()`, the `recalc_escalation` table + `recalc_escalations` view, and the halt surfaced on both registered gauges. See §6 and §7 |
| `0029` | Variance-account comment | `COMMENT ON COLUMN posting_account_map.variance_acct` — corrects `0006`'s immutable header claim that only STD pools need it. See §4.1 |
| `0030` | Isolation, inbox and reseed guards | Rejects `trx_line` and `cost_settlement` inserts above READ COMMITTED, rejects a non-finite `ledger_inbox.posted_at`, and adds the `feed_reseed_pending` flag. See §3a, §6.1 and §7.2 |
| `0031` | Last-purchase basis | Adds `last_purchase` to `pool_provisional_basis`. See §3.2 |
| `0032` | Open shortage | `pool_settlement.short_qty` and `short_value`: the shortage still open at the settled frontier. See §5.1a |
| `0033` | Correction dates | Rejects a cost correction whose journal date is at or before the closed-period frontier. See §3a and §7.2 |
| `0034` | Average cost recalculation | `recalc_owns(pool_method)`: the one SQL definition of the pools that the engine costs. Adds `authoritative_value` and `prior_value` to `cost_settlement`, and the average cost checkpoint `settled_qty` / `settled_value` to `pool_settlement`. Extends `ledger_feed_reseed()` to WAC pools and reseeds once. See §5.1b |
| `0035` | Average cost range | `average_cost_range`: the range of each item, with the date from which it is valid. `average_range_start(sku_id, posted_at)`: the one SQL definition of a range. Adds the open-range checkpoint `resume_at` / `resume_qty` / `resume_value` to `pool_settlement`. Triggers cost the pools again when the configuration or the accounting periods change. See §5.1c |
| `0036` | Average cost adjustment | `trx_line.value_amount`: the value of a manual adjustment. Adds `unapplied_value` and `unapplied_trx_line_id` to `pool_settlement`. See §5.1c |
| `0037` | Range in days | `average_cost_range.range_days`: a range is any number of days from the start of the accounting period, or the full period. Replaces the calendar day and week of `0035`. See §5.1c |
| `0038` | Transfer receipt cost | `trx_line.shipment_line_id`: the shipment that a transfer receipt receives. `transfer_receipt_value()`: the share of the shipment cost that a receipt carries. Adds `circle_trx_line_id` to `pool_settlement` and the view `transfer_circles`. See §5.1d |
| `0039` | Range change while closing | The range of an item can change from the first day of a period in state `closing`. The close recalculates with the new range. See §5.1d |
| `0040` | Standard cost history | `standard_cost` keeps every standard cost with its start in `start_at`, and it is append-only. `standard_cost_at(sku_id, location_id, at)`: the cost that is valid at a time. A later standard cost needs its revaluation trx. The date guard of `0033` also covers the event `revaluation`. See §5.1e |
| `0041` | Receipt value and stock unit | `sku.stock_unit`: the name of the unit of every quantity. It cannot change after the first entry. `trx_line.value_amount` also holds the total value of every receipt. `cost_layer_consumption.value` replaces its `unit_cost`. See §3.4 |
| `0042` | Period reopen | `accounting_period_reopening`: one record for each reopen, with the actor, the reason and the close that it undoes. The transition guard permits `closed → open` only with that record, and only for the latest closed period. `recalc_escalations` names the function. See §7.5 |
| `0043` | New periods | Rejects a new period that starts at or before the closed-period frontier. The transition guard also rejects an update that moves the dates together with the state. See §7.2 |
| `0044` | Waiting entries | `ledger_inbox.retry_at`: the time of the next attempt for an entry that waits for a specific unit. See §3.1 |
| `0045` | Negative stock | `negative_pools`: the pools with negative stock. See §9 |
| `0046` | Pending close | A period in state `closing` takes no new entry, and it can go back to `open`. `ledger_cancel_close()`. See §7.1 |
| `0047` | Entries that cannot post | `ledger_inbox_retry()`, `ledger_inbox_dismiss()` and the status `dismissed`. See §3.1 |
| `0048` | Pool method | The method, item, location and identity key of a pool cannot change after its first entry. See §3.5 |
| `0049` | New snapshots | More rules that search after a lock refuse an old snapshot. See §7.2 |
| `0050` | Late entry wait | `recalc_config.late_entry_wait`: how long a pool waits after a late entry, default one hour. `pool_settlement.recost_wait_from`: when the wait started. `recalc_waiting`: the pools that wait. `recalc_queue_depth` shows their number and leaves them out of the oldest mark. See §5.3a |
| `0051` | Correction gauge | `recalc_corrections`: the corrections and the entries of each pool in the last 24 hours. See §5.3a |
| `0052` | Saved stock | `pool_closed_state`: the stock of a pool at the end of the closed periods, as a start for a full replay. See §5.1f |

Two schema properties are load-bearing rather than incidental:

- **`pool_state` carries no non-negativity constraints on `qty` or `value_sum`.** Quantity is a
  running signal that is never refused (§9, Q3b): a depletion beyond the stock drives the aggregate
  negative, and the view `negative_pools` shows it. `value_sum` is the net posted book value, and the running
  average is *derived* as `banker_div(value_sum, qty)` — never re-rounded incrementally.
- **`trx.UNIQUE (trx_type, source_id)` is the ledger idempotency key.** A pair posts once. A second copy returns the
  first `trx`, or fails if its content is different (§3.1). Engine-generated adjustment transactions satisfy it
  via `cost_adjustment_id_seq`.

## 3. Hot path

Two shapes, both PG-native, chosen per call site. Both share one dispatch (`submit::apply_submission`),
so their semantics differ only in transaction boundary and admission point.

**Direct single-statement (SPIKE-B).** One kept-plan statement per line folds the aggregate mutation,
the `trx_line` write and the `posting_line` on PG's own tuple lock. Data-modifying CTEs
chain off the aggregate mutation, so a failed gate atomically writes nothing.

**Staging-table outbox (SPIKE-A).** The caller's enqueue is an in-tx heap `INSERT` into
`ledger_inbox` — atomicity with the caller's business write is free. Committers drain via
`SELECT … FOR UPDATE SKIP LOCKED ORDER BY id`, applying each envelope through the same dispatch. The
row *is* the status: durable, observable, cleanly re-claimed after a committer crash.

**Per-method behaviour on the hot path:**

| Method | Quantity | Cost | Journal |
|---|---|---|---|
| FIFO / LIFO | No check. The aggregate can go negative | Observed provisional cost recorded on the line, by the pool's basis (§3.2) | A receipt posts its value. An issue posts at the observed cost, and the engine posts the difference to the final cost (§5.4) |
| WAC | No check. The aggregate can go negative | An estimate: the share of the pool value (§3.3), plus a temporary cost for a shortage by the pool's basis (§3.2). The recalc engine makes it final (§5.1b) | Cost leg posts at the estimate |
| STD | No check. The aggregate can go negative | Final: the standard cost of the date | Cost leg posts |
| Specific | The unit must be in stock (§3.1) | Final | Cost leg posts |

**Lock order** is a fixed two-tier global order — `ledger-core` pool-row locks (ascending) strictly
before any commutative tuple lock (ascending pool) — so concurrent mixed-method submissions cannot
deadlock: every transaction acquires all tier-1 locks before its first tier-2 lock, and each tier is
internally sorted.

### 3.1 Failure semantics

Ledger errors surface as SQLSTATEs at the SPI boundary; the parent repo's `P00xx` convention cannot
be used, because pgrx re-reports any SQLSTATE outside its enum as `XX000`.

| Condition | SQLSTATE | Meaning |
|---|---|---|
| `SpecificUnitMissing` | `23000` | A depletion of a specific pool that holds no unit. In the queue, the entry waits |
| `SpecificPoolOccupied` | `23000` | A second receipt to an occupied specific pool (K = 1). In the queue, the entry waits |
| `SpecificQtyMismatch` | `22023` | A depletion for another quantity than a specific pool's whole layer |
| `IsolationLevel` | `0A000` | A write, recalc or close call above READ COMMITTED (§7.2) |
| `LineValue` | `22023` | A receipt without a total value, a negative value, or a value on a line that takes none (§3.4) |
| `StockUnit` | `55000` | A change of the stock unit, or a deletion, of an item with entries (§3.4) |
| `EmptyEntry` | `22023` | An entry with no line that has a quantity or a value (§3.5) |
| `EntryType` | `22023` | An entry of a type that belongs to the ledger, or an unknown type (§3.5) |
| `PoolMethod` | `55000` | A change of the method, item, location or identity key of a pool with entries (§3.5) |
| `EntryConflict` | `23505` | The ledger already has this `(trx_type, source_id)` with another date or other lines |
| `UnknownPool` | `42704` | A line references a `pool_id` with no `pool` row — the most caller-facing of the set |
| `MethodMismatch` | `22000` | A FIFO, LIFO or WAC pool reached `plan_apply`, which plans only STD and specific: a dispatch bug |
| `MissingStandardCost` | `22000` | STD pool (or standard-basis FIFO/LIFO depletion) with no `standard_cost` row |
| `MissingPostingAccounts` | `22000` | Touched pool's `(sku_id, location_id)` has no `posting_account_map` row |
| `MissingVarianceAccount` | `22000` | See §4 — two distinct call sites, one of them close-time |
| `Overflow` | `22003` | BIGINT arithmetic overflowed inside plan math |
| Backpressure reject | `53400` | Pool's unsettled backlog is over bound; admission refused (§5.3) |
| `PeriodClosed` | `55000` | Insert into a closed period; stable `PeriodClosed:` message prefix is the identity (§7) |

**Direct path:** any line failure raises `ERROR` and aborts the whole submission — the `trx` row and
every already-applied line roll back together.

**Staging path:** each submission applies inside a subtransaction. A failure rolls back only its own
writes and marks its row `failed` with the error text; the rest of the batch proceeds. Status updates
commit atomically with the batch's ledger writes, so a mid-drain crash commits nothing and the rows
re-claim cleanly. Transient errors (deadlock, serialization failure, lock timeout, cancel, exhausted
resources) say nothing about the submission. The drain raises them, the batch rolls back, and its rows
stay `pending`.

**A specific unit waits in the queue** (`acct-zrju.3`). Only the receipt of a specific unit has its cost. An entry that
takes the unit out cannot post before that receipt. A receipt cannot post while the unit is still in stock. In the
queue, such an entry stays `pending`, and `error` holds the reason. The drain claims it again after `retry_at`. The
pause is the age of the entry, from one second up to one minute. Other entries continue. The direct path raises
`23000` instead, because its caller sees the error.

**A person decides about a failed entry** (`acct-1vur.18`). `ledger_inbox_retry(id)` puts a failed entry back in the
queue after a correction of its cause. `ledger_inbox_dismiss(id, actor, reason)` gives up an entry that failed or waits.
The row stays, with the name and the reason. An entry with a closed date never gets into the queue, so its sender sees
the error at once. An entry that is not posted stops the close of its period (§7.1).

**An entry that arrives twice posts once** (`acct-zrju.4`). A sender that gets no answer cannot know if the ledger has its
entry, so it sends the entry again. The direct path then writes nothing and returns the id of the first `trx`. In the
queue, the second copy becomes `done`. If the copy has another date or other lines, it fails with `EntryConflict:`,
because one document number then has two contents. The comparison covers the date and, for each line, the pool, the line type,
the source id, the quantity, the value and the shipment. The order of the lines counts only within one pool. The ledger
keeps all these values, so it compares them directly and stores no hash.

The `INSERT` of the `trx` row comes before the checks that read the ledger, because the first copy can make them fail for
the second one. Example: the first copy receives all the units of a shipment, and no unit is left for a second
receipt. Two copies at the same moment do not both post: the second one waits for the first one. A repeat on the direct
path also gets its answer after the period is closed. Two refusals come earlier. A throttled pool refuses a repeat too
(`53400`), and the sender tries again later. `ledger_inbox` refuses each entry with a closed date, also a repeat, so its
sender calls `ledger_submit_trx` with the same content or looks for the pair in `trx`.

**The order in which workers apply entries does not matter.** Two workers can apply the entries of one pool in any
order, and goods can leave before someone records their receipt. FIFO, LIFO and WAC get their final cost from the
engine, in date order. The cost of an STD line depends only on its date. A specific unit waits. The research is in
[`staging-queue-order-2027-01-01.md`](staging-queue-order-2027-01-01.md).

### 3.2 The observed cost of a FIFO/LIFO issue

An issue records a temporary cost. Recalc replaces it with the cost of the receipts that supplied the
quantity. A WAC issue uses the same rule for the quantity that has no stock. `pool.provisional_basis`
selects the temporary cost for each pool:

| Basis | Temporary cost | If that cost does not exist |
|---|---|---|
| `running_avg` (default) | The pool's average before the issue. The last average survives an empty pool | The standard cost, else 0 |
| `last_purchase` | The unit cost of the latest `po_receipt_line` receipt in business order | The `running_avg` rule |
| `standard` | The standard cost of the SKU and location on the date of the issue | The issue is rejected (`MissingStandardCost`) |

A temporary cost of 0 cannot reach a closed period. The quantity that still carries a temporary cost
is a shortage, and a period with a shortage at its end does not close (§7.1).

### 3.3 The cost of a WAC issue: share of value

An issue takes its share of the pool's book value, rounded once:

```
amount = banker_div(value_sum × issue qty, pool qty)
```

The hot path applies this rule in the order of arrival, so its amount is an estimate. The recalc engine
applies the same rule in business order, and that amount is final (§5.1b).

`value_sum` decreases by exactly this amount, and the journal posts exactly this amount. If the
pool has too little stock, the rest of the quantity gets the temporary cost of §3.2, and the amount includes it.
Example: a pool has 2 units worth 20, and 5 units leave. The amount is 20 + 3 × 10 = 50. A receipt of 10 units for 120
then fills the 3 units for 36, so the engine posts the difference of 6. Three properties follow:

- The issue that empties the pool takes all the value that is left. An empty pool has no value in the
  inventory account.
- After a pass reaches the head of the stream, `value_sum` is not negative unless the pool is short.
- `value_sum` is always equal to the net journal amount of the pool.

`value_sum` is negative while the pool is short. With stock on hand it can also be negative for a short time. This
occurs when a pass corrects an issue and another issue
commits before the pass can read it. The estimate of an issue then stops at zero, so the hot path stays
open. The next pass makes every cost exact.

`trx_line.unit_cost` on an issue is the rounded average before the issue. It is for display only. The
estimate is `posting_line.amount`, and `qty × unit_cost` can differ from it. This section replaces the
depletion formula of design-v3.1 §3.1, and the comment on `value_sum` in migration `0003` that permits
a negative value on strict pools.

### 3.4 Stock units and the value of a receipt

Owner decision of 2027-01-01, `acct-zrju.18` and `acct-zrju.13`. The research and the 10 rules are in
[`stock-units-and-cost-precision-2027-01-01.md`](stock-units-and-cost-precision-2027-01-01.md).

**Quantity.** Each item has one stock unit, and `sku.stock_unit` holds its name. A quantity is a whole number of
stock units. The stock unit is the smallest step in which the item moves, for example one gram of steel. Only amounts
of money are in millionths. This replaces design-v3.1 §3.0, which says that quantities are in millionths too.

The stock unit cannot change after the first entry of the item, and such an item cannot be deleted. Both attempts
fail with `StockUnit:` (SQLSTATE `55000`). A different unit needs a new item. The change waits for submissions under
way. It does not search `ledger_inbox`, so a caller makes sure that no envelope of the item is still pending.

**Value.** A receipt sends its total value, and the ledger stores and posts exactly that value. It does not accept a
unit cost. `trx_line.unit_cost` of a receipt is the value divided by the quantity, rounded, and it is for display.
Example: 3,000 kg for 1,000.00 is 3,000,000 g. The ledger posts 1,000.00 and shows 0.000333 for one gram.

| Method | What takes the value out again |
|---|---|
| WAC | The share of the pool value (§3.3) |
| FIFO / LIFO | The share of the layer value: `layer value left × quantity taken / layer quantity left`, rounded once. The issue that empties the layer takes the rest |
| Specific | The one issue takes the whole layer value |
| STD | The stock has the quantity × standard cost. The receipt posts the difference from its value to the variance account |

A receipt that fills a shortage gives each short issue its share in the same way. So no method loses value: at the head
of the stream, the value of the receipts is the value of the issues, plus the value of the stock, plus the purchase
variance of STD. A standard cost stays a
whole number of millionths for one stock unit.

**Rules for documents.** These four rules belong to the port of the document layer, and the ledger cannot enforce
them:

- A document converts its quantity with the exact factor and rounds once. It keeps its own quantity, unit and factor.
- If a line arrives in parts, each part is the converted total up to now minus the earlier parts. The same rule
  divides the value.
- A line whose quantity rounds to zero stock units fails.
- A document converts its value to the currency of the ledger before it submits (§9, Q7).

### 3.5 What an entry and a pool must keep

Built as `acct-zrju.5`. These rules stop bad input before it writes anything:

- **An entry needs a line.** A line with no quantity and no value says nothing, and the ledger skips it. An entry with
  only such lines fails with `EmptyEntry:`. If the ledger took it, its `trx` row would use the `(trx_type, source_id)`,
  and the real entry would then fail with `EntryConflict:`.
- **A caller submits only its own types.** These are `po_receipt`, `wo_completion`, `inv_adjustment`,
  `transfer_shipment`, `transfer_receipt` and `manual_adjustment`. The engine numbers its `cost_adjustment` entries from
  a sequence. An entry of a caller can take such a number, and then a pass of the engine fails. Other types fail with
  `EntryType:`.
- **The method of a pool stays after the first entry.** The hot path and the engine read the method from the `pool` row
  each time, so a change also applies to the old entries. A change fails with `PoolMethod:` (SQLSTATE `55000`). The
  item, the location and the identity key stay too. A different method needs a new item. The change waits for
  submissions under way, and later submissions read the new method. `provisional_basis` can change, because it sets only
  temporary costs.

In the queue, an entry that breaks one of the first two rules gets the status `failed` (§3.1).

### 3a. The `posted_at` write contract

**The contract.** Every submission carries `posted_at`, which lands on every `trx_line` it writes.
`posted_at` **MUST be the true business/effective time of the event** — the date the inventory
movement actually happened in the business, not the moment the row reached the database.

**Why it is load-bearing.** The recalc engine replays each pool in `(pool_id, posted_at, id)` order
(R-1). That order *is* the costing chronology: which layers a depletion consumes, and therefore its
authoritative cost, is determined by where `posted_at` places it in its pool's stream. `id` is the
deterministic within-date tiebreak, not a substitute.

**No constraint can enforce it.** The database cannot know an event's real business date. `NOT NULL`
is schema-enforceable; truthfulness is an SPI-contract obligation on the caller. Nor is recency a
valid proxy — **backdated events are admitted by design** (that is R-2, the whole reason the engine
replays rather than forward-scans), so "close to now" is not a test of correctness.

**Prohibited writer patterns:**

- **Wall-clock defaults.** A writer that stamps `now()` because the business date was inconvenient to
  thread through silently converts business chronology into commit chronology.
- **Constant or near-constant stamps.** The precedent is concrete: the v3.1 harness stamped a
  compile-time constant on every submission, producing two distinct values across an entire run —
  which degrades R-1 to pure `id` order and erases the business-order signal the engine exists to
  honour.
- **Deriving `posted_at` from ingestion batching.** The batch boundary is a property of the
  transport, not of the business event.

**The one exception, and it is the engine's own.** The `trx` and `trx_line` rows of a cost adjustment
are stamped `posted_at = now()`, the time of the run, so that their own feed delivery cannot lower a
recost floor and loop the pool. These rows are excluded from replay, from the gauges, and from the
`trx_line` period guard.

**The accounting date of a correction is on its journal row.** `posting_line.posted_at` of a correction
is the `posted_at` of the issue that it corrects, so the cost stays in the period of the issue. The
close sweep dates its residue in the last instant of the period that it closes, because a residue
belongs to a pool and not to one issue. A period report reads `posting_line.posted_at`. An audit of the
run reads `posting_line.created_at`, or the `posted_at` of the adjustment's `trx`. `0033` rejects a
correction dated at or before the closed-period frontier.

**The mechanical guards** (`0027`). Truthfulness is unenforceable, but three things around it are, and
the migration is mostly a *lock* rather than an addition:

- **`NOT NULL`** on `trx.posted_at`, `trx_line.posted_at`, `posting_line.posted_at` and
  `ledger_inbox.posted_at`. Already held, per column, since `0003` (`trx`), `0004` (`posting_line`),
  `0007` (`trx_line`, with the D1 denormalization) and `0011` (`ledger_inbox`); audited, unchanged.
  `0027`'s own header attributes these to `0001`/`0011`, which is wrong — `0001` creates only enums —
  and, being applied, it is immutable; this section is the authority, as §4.1 is for `0006`.
- **No column default — the load-bearing one.** None of those columns carries a default, so a writer
  that omits `posted_at` gets a `NOT NULL` violation instead of silently inheriting `now()`. A
  `DEFAULT now()` added later would convert every such bug into precisely the constant-stamp failure
  mode above, invisibly. `0027` pins this, and a test asserts no `posted_at` column is nullable *or*
  defaulted.
- **Staging-path validation.** `ledger_inbox` is the one route by which a producer writes the ledger
  without passing through `ledger_submit_trx`, so it gets a `BEFORE INSERT` guard of its own.
- **`COMMENT ON`** both columns, so the contract is legible at the schema rather than only here.

**A future-side bound is declined, deliberately.** The past side is already bounded (§7's closed-period
guards and the monotonic frontier). Business events legitimately carry future effective dates — a
scheduled receipt, a dated transfer — so a horizon would fail closed on legitimate documents while
doing nothing about the actual risk, which is a *wrong* date rather than a far one. Tests pin that
far-past and far-future both admit.

That decline was conditional on closing the one hazard future-dating does create, which was real: the
feed's floor-lowering statement did not exclude the engine's own `cost_adjustment_line` output. Those
rows stamp `now()`, which normally sorts above every frontier — but a pool whose head event is
future-dated has a frontier *above* `now()`, so the engine's own adjustment delivers below it, lowers
a recost floor, and triggers a re-fold that emits another adjustment: a self-sustaining loop. Fixed at
the root by filtering `line_type` there.

**Writer audit: clean.** `ledger_submit_trx` takes `posted_at` from the caller with no fallback. Engine
and close-sweep `trx_line` rows stamp `now()` by design and are excluded from replay. The bench
workload stamps a varying time per operation plus its deliberate backdate injector, so it exercises
business-order ≠ commit-order rather than collapsing it. One real finding was fixed: the bench universe
seeded `accounting_period` bounds from a session-dependent `current_date`, now pinned to
`(now() AT TIME ZONE 'UTC')::date`. (**D1**, the denormalized column and its index, shipped in `0007`.)

## 4. SPI surface

Callers send **inventory facts only**: `(pool_id, line_type, qty)` per line, plus the
transaction's `trx_type`, `source_id`, and `posted_at`. Callers carry no chart-of-accounts knowledge.
A receipt also has `value`, its total value, which can be 0 (§3.4). A manual adjustment of a period weighted average
has a signed `value` and `qty` 0 (§5.1c). A transfer receipt has `shipment_line_id` and no `value` (§5.1d). An issue
has no `value`. A line with an unknown field fails, so an old `unit_cost` cannot pass unseen.

- `ledger_submit_trx(trx_type, source_id, posted_at, lines) → trx_id` — the direct path. `posted_at`
  is RFC3339 text and is bound by §3a. The same call again returns the same `trx_id` (§3.1).
- `ledger_staging_drain(limit)` — claims and applies pending `ledger_inbox` rows.
- `ledger_recalc_step()` — one claim-driven recalc worker tick (§5).
- `ledger_settle_pool(pool_id)` — on-demand: drain one pool to its stream head synchronously.
- `ledger_close_period(period_id, actor, force) → report` — see §7.
- `ledger_cancel_close(period_id) → boolean` — stops a pending close. See §7.1.
- `ledger_inbox_retry(id)`, `ledger_inbox_dismiss(id, actor, reason)` — see §3.1.
- `ledger_reopen_period(period_id, actor, reason) → report` — see §7.5.
- `ledger_change_standard_cost(sku_id, location_id, unit_cost, start_at) → standard_cost.id` — see §5.1e.
  `start_at` is RFC3339 text.

**Account resolution.** The ledger resolves `debit` / `credit` from `posting_account_map`. Posting
accounts and standard cost are *configuration*, not contended hot state, and the two paths read them
at different points: the ledger-core path (STD/specific) hydrates them **under the pool-row lock**,
while the commutative path (WAC/FIFO/LIFO) resolves them in the single **unlocked reference read**
that precedes any write. Each operation's pair is stored in the **receipt** (inventory-increase)
direction; the engine uses it as-is for receipts and **swaps** it for depletions. `line_type` selects
the operation: `receipt ← po_receipt_line`; `transfer ← transfer_shipment_line / transfer_receipt_line`;
`build ← wo_output / wo_backflush`; `scrap ← wo_scrap`; `adjustment ← inv_adjustment_line /
manual_adjustment_line`; `revaluation ← revaluation_line`. A caller cannot submit the trx type
`revaluation_run` or the line type `revaluation_line`. Only `ledger_change_standard_cost` writes them.

A touched pool whose `(sku_id, location_id)` has no map row **fails loud** (`MissingPostingAccounts`)
at submit time, for every method.

**Admission control.** The direct path probes the throttled set before any write and rejects with
`53400`; the staging path is gated by a `BEFORE INSERT` trigger on `ledger_inbox`. The probe is one
lookup against a normally-empty primary key, which is simultaneously the cheap global "backpressure
active" flag and the per-pool consult — alt-C's read-free property is preserved in the common case.
`ledger_staging_drain` applies **already-admitted** envelopes unchecked: admission is the only gate,
and accepted work is never retroactively failed.

### 4.1 The variance account is required for every gate-scoped FIFO/LIFO pool

`posting_account_map.variance_acct` is nullable, and `MissingVarianceAccount` is raised from **two
distinct call sites** with different timing:

1. **Submit time** — an STD receipt whose actual cost differs from standard needs a variance account
   to absorb the purchase-price variance (`ledger_core::standard`).
2. **Close time** — the close sweep posts each pool's settlement residue as a zero-qty
   `cost_adjustment_line` against `variance_acct`. This applies to **every gate-scoped FIFO/LIFO
   pool**, whose residue is only defined at full settlement.

The operational rule is therefore: **every FIFO/LIFO pool needs `variance_acct` set**, whether or not
it will ever see an STD receipt. Only FIFO/LIFO pools are ever swept — the sweep bails loud on any
other method — so the rule is scoped to them, not to all pools.

A FIFO or LIFO pool configured without one succeeds on every hot-path write and every recalc pass,
then fails loud at the **first close that produces a nonzero residue**. All values are exact (§3.4), so a residue
exists only if the book value is wrong. Do not rely on a
close to surface the misconfiguration: populate `variance_acct` for every pool at configuration time.

> Migration `0006`'s header comment states the opposite ("pools that are never STD never need it"), as
> does the `ledger_core::snapshot` doc comment. Both predate the close sweep. `0006` is applied and
> therefore immutable, so the correction ships as `0029`, a `COMMENT ON COLUMN` on the column itself
> where `\d+` and any schema browser will surface it. **This section is the authoritative statement of
> the rule.**

## 5. Recalc engine

The engine assigns the final cost of every FIFO, LIFO and WAC issue. Each issue first posts an estimate (§5.4, §5.1b),
and the engine posts the difference. Only the engine knows the layers of a FIFO or LIFO pool. Its backlog gates whenever any
authoritative cost is needed — not merely when a correction lands.

### 5.1 The pass

`ledger_recalc_step()` is one worker tick, in one transaction:

1. **Claim** one dirty pool from `recalc_queue` (`FOR UPDATE SKIP LOCKED`, oldest mark first). A pool that waits
   after a late entry is not claimed (§5.3a). The
   queue-row lock *is* the per-pool exclusivity the serial fold requires. STD and specific pools drain as
   free no-ops — the feed is method-agnostic, and the engine decides per pool what a pass means.
2. **Replay** the pool's physical events in R-1 `(posted_at, id)` order through
   `ledger_core::strict_fold` or `ledger_core::average_fold`. A clean pool replays **incrementally** from the persisted
   layer state at `settled_through` (the live checkpoint — **D11** — O(new events), the steady state);
   a pool with a recost floor set, with an open shortage, or with no frontier yet, makes a **full
   replay**, from the saved stock of §5.1f or from the first entry. `cost_adjustment_line` rows are engine output and are
   never replay input.
   > **D11 — one saved stock at the closed frontier.** A replay from the first entry is always correct, and it is the
   > baseline of every test. But its cost grows with the whole history of the pool. So the engine keeps one more stock
   > for a pool: the stock at the end of the closed periods (§5.1f). It is a cache, and a full replay can start there.
   > The first version of D11 had no such stock. It assumed that a saved stock helps only for an entry in a closed
   > period. But each late entry in an open period replays the closed periods too, and no entry can change them.

3. **Write generation N** in the same transaction: a `cost_settlement` + `cost_layer_consumption` row
   set per depletion newly costed or whose authoritative cost changed, and one `cost_adjustment` trx
   wrapping a `cost_adjustment_line` + `posting_line` per nonzero delta (authoritative value − prior value),
   routed through the depletion's own operation pair and swapped to depletion direction (a negative
   delta reverses). **Zero-delta passes write nothing and do not bump the generation.**
4. **Materialize** the open layers at `pool_state.layer_id > 0` — the next pass's checkpoint, and only the rows
   that changed — and
   fold the net GL delta into the aggregate's `value_sum`.
5. **Settle**: advance `settled_through_*`, bump the generation *iff* anything was written, and clear
   the recost floor **only if it still equals the claimed value** — a feed batch may have lowered it
   mid-pass, and that newer floor must survive.
6. **Queue decision**, on the freshest snapshot: drop the claim's queue row unless the floor survived,
   a fresh tail exists past the new frontier, or an unscanned mid-pass commit landed *inside* the
   replayed range (the engine lowers the floor for that one itself — its feed mark hit the
   claim-locked row's `DO NOTHING` and nothing else would recover it). A kept row is **re-stamped to
   the back of the line**, so a hot pool cannot starve its siblings.

**Crash safety.** The whole pass is the caller's transaction. An abort leaves the queue row, the floor,
and generation N−1 untouched; the retry recomputes the same deterministic pass.

**Claim protocol.** The claim statement locks *only* the queue row; settlement state is read after the
lock lands, on a fresh snapshot. Reading through a join inside the locking statement would surface
EvalPlanQual-mixed rows — a new queue tuple with a snapshot-stale generation — under concurrent
requeue. The settle additionally clamps the generation write monotonic, and a blocking claim that
finds its queue row deleted re-ensures and retries.

### 5.1a Shortages: a receipt fills before it opens a layer

An issue can exceed the stock on hand. The quantity that no layer supplied is a **shortage**, and it
carries the issue's observed cost. Owner decision, `acct-1vur.14`:

- Every inbound line fills open shortages before it opens a layer. This applies to purchase receipts,
  work order output, transfers and adjustments alike. Only the quantity that remains opens a layer.
- The oldest short issue fills first, under FIFO and under LIFO.
- The receipt's share of value (§3.4) replaces the observed cost for the quantity it fills. The pass posts the
  difference as an ordinary generation delta (§5.2), and `cost_layer_consumption` links the issue to
  the receipt.

So a pool never holds an open shortage and an open layer together, and layer quantity less shortage is
always the on-hand quantity. If a fill leaves the value of the issue unchanged, the pass writes no new
generation, so that fill has no consumption row.

The checkpoint layers cannot express a shortage. `pool_settlement.short_qty` records that the pool was
short at the frontier, and the next pass is then a full replay (§5.1f). The pool returns to incremental
replay after the shortage is filled.

### 5.1b Moving weighted average

Owner decision of 2027-01-01, `acct-1vur.16`. The final cost of a WAC issue is the average at the date and
time of the issue. The engine replays the pool in `(posted_at, id)` order through
`ledger_core::average_fold`:

- A receipt adds its quantity and value to the stock.
- An issue takes its share of the stock's value (§3.3). The issue that empties the stock takes all of it.
- If the stock is too small, the rest of the issue is a shortage at its observed cost. The next receipt
  fills the oldest shortage first, at the receipt cost, as in §5.1a. Only the quantity that remains enters
  the stock.

A shortage in date order is possible although the pool never is negative in arrival order. This occurs when an issue
has an earlier date than its receipt.

Example: a pool receives 10 at 100, and then issues 5 at the estimate 500. Later, a receipt of 10 at 200
arrives with an earlier date. The pass changes the issue to 750 and posts a correction of 250 on the date of the
issue. The pool keeps 15 units with the value 2,250.

Two parts differ from FIFO and LIFO:

- **Checkpoint.** `pool_settlement.settled_qty` and `settled_value` hold the stock at `settled_through_*`. A
  WAC pool has no layer rows and no `cost_layer_consumption` rows.
- **No residue.** Every posting changes `value_sum` by its exact amount. So at the head of the stream
  `value_sum` equals the recalculated stock less an open shortage. The close makes sure that this is true,
  and it aborts with `AverageMismatch:` if it is not.

WAC pools are also in the scope of backpressure (§5.3), the gauges, the reseed (§6.1) and the close gate
(§7.1). If entries arrive in date order, every estimate is exact and the pass posts no correction.

### 5.1c Period weighted average

Owner decision of 2027-01-01, `acct-zrju.16`. All issues of one range get one average:
`(opening value + receipts + adjustments) / (opening quantity + receipts)`. The issues take their shares of the
value one after another, as in §3.3, so an empty pool keeps no value.

**The range.** `average_cost_range` holds `moving`, `days` (with the number in `range_days`) or `period` for an
item, with the date from which it is valid. It applies to all locations of the item. An item without a row uses the moving weighted
average. `average_range_start()` gives the start of the range for an entry. Days are UTC days, as in the
period close.

- The first range starts on the first day of the accounting period. Each later range starts where the previous
  one stops.
- The last range stops at the end of the period, so it can be shorter. With 7 days, a month of 31 days has the
  ranges 1 to 7, 8 to 14, 15 to 21, 22 to 28 and 29 to 31.
- If the number of days is larger than the period, the full period is one range.
- For dates that no period covers, the count starts on the day after the previous period. Without a previous
  period, all those dates form one range.

**Configuration changes.** A change is valid only from the first day of an open accounting period. Otherwise the
trigger rejects it with `AverageRange:` (SQLSTATE `55000`). The first choice is free while the item has no
entry, and its date is `-infinity`. A change queues a full replay of each pool that has entries on or after the
date. A new or deleted accounting period moves the limits of ranges, so it also queues the pools that use a
range. The trigger rejects it if it changes the cost of closed entries.

**The fold.** In each range, `ledger_core::average_fold` applies the receipts first, then the adjustments, and
then the issues. A receipt fills the oldest shortage of an earlier range first (§5.1a). If a range has too little
stock for its issues, the rest is a shortage until a receipt of a later range fills it.

**Checkpoint.** A later entry of an open range changes every issue in that range. So the pass stores the start of
the last range in `resume_at`, and the stock before it in `resume_qty` and `resume_value`. The next pass reads
the stream from there.

**Manual adjustment.** The caller sends a `manual_adjustment_line` with `qty` 0 and a signed
`value`. The hot path posts the value to the adjustment accounts, and it adds the value to `value_sum`. The
engine then gives every issue of the range, and the closing stock, a share of it. The submit rejects an adjustment
of a pool that has no period weighted average on that date. An item cannot change to `moving` on dates that
hold an adjustment. If such a change and an adjustment commit at the same moment, the adjustment stays unapplied.
To recover, set the range again.

**Unapplied adjustment.** A range cannot carry a value if it has no quantity, or if its total value becomes
negative. The value then stays in `pool_settlement.unapplied_value`, outside the recalculated stock. The
period close aborts with `UnappliedAdjustment:` (SQLSTATE `55000`), also with `force`. The operator posts the
missing receipt, or reverses the adjustment in the same range.

Example: a July range opens with 10 units worth 1,000. Two issues take 2 and 3 units. An adjustment of 500 makes
the average 150, so the issues cost 300 and 450. The closing stock is 5 units worth 750.

### 5.1d Transfers

Owner decision of 2027-01-01 (rule 13), `acct-zrju.15`. A transfer is two entries: a shipment from one location,
and one or more receipts at other locations. A receipt takes its cost from its shipment.

**The entry.** A `transfer_receipt_line` names its shipment in `shipment_line_id`, which is the `trx_line.id` of a
`transfer_shipment_line`. The caller sends no cost. The submit rejects a receipt with `TransferReceipt:`
(SQLSTATE `22023`) in these cases:

- The shipment does not exist, or it has a later date than the receipt.
- The two pools are the same pool, or they differ in item or in cost method.
- The receipts take more units than the shipment has.

**The value.** The receipts of one shipment share its value in the order of entry. After `n` of `Q` units, they hold
`round(value × n / Q)` together. So a complete transfer moves exactly the value of the shipment, and nothing stays
in transit. For example, a shipment of 3 units worth 1,000 arrives as 333, 334 and 333.

**Corrections.** A pass that changes the value of a shipment queues the receiving pools, and it sets their recost
floor at the receipt. The pass of a receiving pool then posts the difference for the receipt, dated on the receipt.
The receipt also gets a `cost_settlement` row, but only if its value changed. A chain of locations needs one pass per
location. A standard cost pool keeps its own standard cost, and the difference is a variance. The engine does not
own standard cost pools, so a change of the sender's standard cost posts this correction itself (§5.1e).

**Locks.** The passes of one item never run at the same time, because one pass writes to the settlement row of
another pool. Each pass holds the advisory lock `(32023, item)`. A worker skips an item that is in work. Each pass
also holds `(32024, 0)` shared, and a close holds it exclusively. So a close waits for the workers once, before it
locks a row, and workers claim nothing during a close.

**Circles.** A receipt can depend on itself. Example: location A ships to B, and B ships a part back to A. With one
average for the full period, the cost at A depends on the return, and the return depends on the cost at A. Then
no order of calculation gives a final cost. This needs a shared range or a shortage, because without them a
shipment depends only on earlier entries.

`ledger_core::find_transfer_circle` searches the open entries of the item before a pass publishes costs. If the cost of
the pool depends on a circle, the pass writes no cost. It records a receipt of the circle in
`pool_settlement.circle_trx_line_id`, and the view `transfer_circles` lists the stopped pools. The pool
then leaves the queue. Only a new entry or a new range can change the result, and each of those queues the pool again.

The period close counts a stopped pool as unfinished. With `force`, it aborts with `TransferCircle:` (SQLSTATE
`55000`). The operator has two ways out:

- Set a shorter range, or `moving`, from the first day of the open accounting period.
- Enter the receipt that is missing from a short pool, with its true date.

These limits are known:

- A stopped pool gets no new cost for any of its entries. So a circle in a later open period also blocks the close
  of an earlier period.
- A pool that received goods from a stopped pool keeps the last known cost until the circle ends. Its sender blocks
  the close.
- If a pool is short, the search can also report a circle when the returned goods fill only another short issue.

### 5.1e Change of a standard cost

Owner decision of 2027-01-01, `acct-zrju.11`. The research and the 11 rules are in
[`standard-cost-revaluation-2027-01-01.md`](standard-cost-revaluation-2027-01-01.md). `standard_cost` keeps each
standard cost with the time from which it is valid. An entry uses the standard cost of its own date, and an entry
at the exact start uses the new one.

**The change.** `ledger_change_standard_cost` adds the cost and posts the difference in one transaction. The new
cost is valid from `start_at` to the next change. With `delta = new - old`, the call posts:

| Date | Amount | Accounts |
|---|---|---|
| The start | stock at the start × `delta` | Inventory and revaluation |
| The next change, if there is one | -(stock at that time) × `delta` | Inventory and revaluation |
| Each entry between them, on its own date | quantity × `delta` | Inventory, and the cost account of an issue or the variance account of a receipt |
| Each receipt of a shipment between them, on the date of the receipt | quantity × `delta` | Variance and transit |

Example: the stock is 10 on July 1 at a standard cost of 100. On July 2, a receipt of 5 and an issue of 4 post. A
later call sets 120 from July 1. It posts +200 on July 1, and +100 and -80 on July 2. The stock is 11 units worth
1,320.

The trx has the type `revaluation_run`, and its `source_id` is the id of the `standard_cost` row. It has one
`revaluation_line` for each pool, dated at the start. Each corrected entry gets a `cost_adjustment_line` that names
it in `source_trx_line_id`, with the same dates as a correction of the engine (§3a). Every amount is a whole
multiple of a quantity, so nothing needs rounding.

**Late entries.** An entry with a date before a change posts at the standard cost of its own date. The same
submission also posts quantity × (new - old) to the revaluation accounts on the start of each later change.
`pool_state` always holds the quantity at the newest standard cost.

**Rules of the start.**

- The start is in an open period and not in the future. A start in a closed period fails with `PeriodClosed:`
  (SQLSTATE `55000`), and a future start with `StandardCost:` (SQLSTATE `22023`).
- The first standard cost of an item at a location has no start. It is valid for all dates.
- A second change with the same start replaces the first and posts the difference. In this way, a user corrects a
  wrong cost. The same call again posts nothing.

**Scope.** A change covers every standard cost pool of one item at one location. It does not cover work in process.
A transfer in transit keeps the standard cost of the shipment date at the sender. A return enters the stock at the
standard cost, and the difference from its entered cost is a variance.

**Guards.** Rows of `standard_cost` never change. At commit, the database rejects a later standard cost without its
revaluation trx, if the item has a standard cost pool at the location. The first cost is an ordinary insert.

**Locks.** The change locks the `pool` table in `SHARE` mode, so no new pool can appear. Then it locks the pool rows, as a
submission does, and the shipments in its range, as a transfer receipt does. A receipt under way finishes first and
gets a correction. A later receipt reads the new cost. A transfer receipt and an issue in one submission can form a
deadlock with a change, and Postgres then aborts one of them. The caller repeats it.

### 5.1f Where a full replay starts

Owner decision, `acct-m0ab.3`. Research: `late-entry-cost-research-2027-01-02.md`, option 2.

A late entry, an open shortage or a reseed makes the engine replay a pool. No entry can change a closed period (§7.2),
so the stock at the end of the closed periods is final. `pool_closed_state` holds that stock for a pool: the open
layers of a FIFO or LIFO pool, or the quantity and the value of an average cost pool.

- **The first full replay after a close saves the stock.** It reads the entries after the older saved stock, or from
  the first entry ever if there is none. When it passes the end of the closed periods, it saves the stock there. Each
  later full replay starts at that stock and reads only the entries after it.
- **The close saves nothing.** A close reads only the entries without a final cost. To save the stock, it must read
  all entries of the period again, and new entries of those pools wait during that time. A pool without late entries
  needs no saved stock.
- **Each closed entry is compared once more.** The replay that saves the stock first compares the closed costs with
  its own. If they differ, the pool halts (§7.3) and the replay saves nothing. So a saved stock means that the closed
  costs before it are right.
- **A floor before the saved stock asks for everything.** A reseed (§6.1) sets the floor at the first entry, and a new
  average range (§5.1c) sets it at `-infinity`. Both replay from the first entry.
- **A reopen deletes the saved stock** of each pool, if its time is after the periods that stay closed.

The table is a cache. Without a row, the engine gets the same costs from the first entry. A closed period has no open
shortage and no unapplied adjustment, because the close refuses both, so a stock without them is complete. A range of
§5.1c never crosses a period end, so the stock is never in the middle of a range.

The report of a pass has `full_replay`, and `from_closed_state` if the replay started at the saved stock.

`acceptance_closed_state` counts the entries that each pass reads. C14 compares the costs and the saved stock with an
independent calculation, after random entries, transfers, closes, reopens and reseeds.

The engine holds the entries of one replay in memory. There is no limit for this size. After the first replay, it holds
only the entries after the last close.

### 5.2 Idempotency (generation-delta, Model 1)

The authoritative cost of a depletion is its **max-generation `cost_settlement` row**;
`prior_value` is the `authoritative_value` of generation N−1 (or the posted estimate at N = 1), and the two
unit costs are for display. The GL
posted is exactly the delta. This yields the re-run contract directly: a repeated pass over an
unchanged stream computes identical costs, finds zero deltas, posts nothing, and does not bump the
generation. A genuine re-cost posts exactly the inter-generation difference — never a double-post,
never a compensating pair.

The `cost_layer_consumption` history is append-only and generation-keyed: an R-2 re-cost writes a
fresh generation rather than deleting the prior one. The GL stays one `cost_adjustment_line` per
depletion (the net delta); the per-layer detail lives in the linkage table.

### 5.3 Backpressure

A deliberate, lazily-engaged re-coupling that stops the physical plane running arbitrarily far ahead
of authoritative cost on FIFO, LIFO and WAC pools. The bound metric is the per-pool **unsettled-event count**
(`recalc_backlog.pending_events`).

Ownership splits at the events that move the metric: the **feed** increments the counter for delivered
physical events of those pools and engages at the bound; the **engine** resets the counter to the exact
committed tail above the new frontier at every settle — wiping feed-lag skew so it never drifts —
applies the same bound to its own reset, and releases at the low-water mark. Bounds live in
`recalc_backpressure_config` (defaults 200 / 20). Those bounds keep the lever off with wide headroom
in a healthy system — the soak's healthy profile peaks at **6** unsettled events per pool against a
bound of 200 — while still engaging within tens of seconds under a stalled engine (soak §8).

The feed's apply order is load-bearing — **floors → counter bumps → marks** — because the mark is what
guarantees a future engine pass. A pass can settle events whose delivery is still in flight; the late
bump then lands stale counts on top of that pass's committed reset, and the *trailing* mark re-creates
the queue row the pass deleted, so the guaranteed follow-up pass wipes the residue and releases any
spurious engage. Marks-first would leave a permanently throttled pool with an empty tail.

Row-lock order, shared by every writer (feed apply, engine pass, close sweep):
`pool_settlement → recalc_backlog → recalc_backpressure`, multi-pool writers ascending by pool id.

**Scope.** The bound is the *un-costed tail*. A backdated/backfill flood is a different axis: those
events settle promptly while invalidating already-settled costs behind them, so they never accumulate
in this counter. Their cost is re-cost write amplification. The wait of §5.3a bounds it.

### 5.3a The wait after a late entry

Owner decision, `acct-m0ab.1`. Research: `late-entry-cost-research-2027-01-02.md`.

A late entry has a date before entries of its pool that already have a final cost. Each pass for a late entry reads the
pool again (§5.1f) and can correct every later issue. Ten late entries in ten passes can write ten corrections
for one issue. So the pool waits after its first late entry, and one pass handles everything that came until then.

- `recalc_config.late_entry_wait` is the length of the wait for the whole system. The default is one hour. The value 0
  means no wait. With `infinity`, only a close or `ledger_settle_pool()` makes the costs final.
- The wait starts when the feed delivers the first late entry. A later one does not start it again. An entry that arrives
  during a pass belongs to the next pass, and its wait starts with that pass.
- The whole pool waits, also its entries in date order. Until the pass, they have the estimate of the hot path.
- A pool without a late entry does not wait.
- The wait ends early if the unsettled entries reach half of the bound of §5.3. So a wait alone never causes a refusal.
- The wait of every pool ends if a period is pending close. `ledger_close_period()` and `ledger_settle_pool()` never wait.
- A correction that the engine itself causes does not wait: the receipt of a corrected shipment (§5.1d), a new average
  range (§5.1c), a reseed (§6.1). If the pool already waits, the correction joins that pass.

Two entries that are saved at almost the same time can arrive in the wrong order. The second one is then a late entry too.

The wait changes when a cost becomes final, never the final cost. R13 and the transfer net test this with random waits.

The view `recalc_waiting` is the one definition of the rule. The engine reads it, and it shows an operator until when
each pool waits. The view `recalc_corrections` shows the corrections and the entries of each pool in the last 24 hours.
One correction for each issue is normal, because the hot path posts an estimate. Many more corrections than entries mean
that late entries correct the same issues again and again. A longer wait then helps.

### 5.4 The journal entry of a FIFO or LIFO entry

Decided with convergence Q2 (`design-v3.2-backport-document-cost.md` §5.4, option c), built as `acct-zrju.7`. Every FIFO
and LIFO entry posts to the journal in the same statement that moves the aggregate:

- A receipt posts exactly its value (§3.4). One statement serves the receipts of WAC, FIFO and LIFO.
- An issue posts its quantity at the temporary cost of the pool's basis (§3.2).
- A transfer receipt posts its share of the shipment's latest value (§5.1d).

The engine then posts the difference between the final value and the posted value, on the date of the entry (§3a). So the
first prior value of every issue is the amount in the journal (§5.2). The engine fails if an issue has no journal row.

Example: a pool receives 10 at 100 and 10 at 300. The journal has 4,000 in stock. An issue of 15 leaves at the average
200, so the journal posts 3,000 to the cost account. Under FIFO the final cost is 2,500. The engine posts 500 back, and
the stock account has the last 5 units at 1,500.

Each statement posts exactly the amount that it moves in `value_sum`. So the inventory account of a pool is equal to
`value_sum` at every moment, for WAC, FIFO and LIFO. V2 compares the two.

The residue of a close (§7.1) has a matching journal value. The value that it moves came from an entry that the journal
already has, for example a receipt that the engine never saw. So the sweep posts it, and the next close after a reopen
posts the opposite.

The extra journal row adds work to each FIFO and LIFO entry. The size of that cost is not measured. The measurement belongs
to the baseline of `acct-63qs.6`.

### 5a. The mid-period valuation read contract

This is an **interface rule** for any consumer reading inventory value between closes.

- **Materialized layers are authoritative.** `pool_state` rows at `layer_id > 0`, together with the
  `cost_settlement` max-generation rows, are the engine's authoritative output. A consumer that needs
  a correct number reads those.
- **The aggregate `value_sum` is provisional until close.** The `layer_id = 0` row is a running
  commutative signal maintained by the hot path and reconciled by each engine pass. Between passes it
  reflects observed provisional costs, not authoritative ones.
- **How wrong it can be is measured, not assumed.** Under ±40% receipt-cost volatility with 5%
  backdating, the provisional plane runs **~22–30% wrong per depletion** on average until recalc trues
  it up (`bench/soak-results.md` §3). The bias is *directional*, not mean-zero. Measuring
  **Δ = authoritative − provisional**: FIFO's Δ is negative, i.e. **the provisional plane overstates**
  — old cheap layers anchor the authoritative below it. Under a monotone rising trend LIFO's Δ flips
  **positive**, i.e. **the provisional plane understates** — authoritative draws come from the newest,
  most expensive layers while the observed running average lags behind. Because the error is
  directional it accumulates into a real period-level misstatement rather than cancelling; a consumer
  netting the two methods against each other would see it cancel, which is precisely why the gauges
  are per-pool rather than global. The trend profile is a different workload shape — 0.5×→1.5× rising
  cost at 10% backdating, not the ±40%/5% characterization run — and reaches 36.0% on FIFO.
- **Every difference has an entry.** `value_sum` is always the value of the receipts, less the observed value of
  the issues, less the corrections. An issue at a rounded observed cost can empty the pool and leave a small value in
  `value_sum`. The next pass takes exactly this value out. So V2 compares every pool, without an exception.

**Consequence for consumers:** any report that must tie out to the general ledger reads post-close, or
reads layers. Mid-period aggregate reads are decision-support numbers with a known error band.

## 6. Feed

The feed is a **logical-decoding replication slot** delivering `trx_line` inserts in commit order with
a durable, resumable cursor. It is not a `WHERE id > watermark` scan (which has a silent
identity-vs-commit-order gap) and not a hand-rolled watermark column; both reimplement in application
code what the slot provides. **No watermark table exists or may be added.**

**Transport (resolved).** `pgoutput` consumed over the **SQL logical-decoding interface**
(`pg_logical_slot_peek_binary_changes` + explicit `pg_replication_slot_advance`), not the streaming
replication protocol. Peek/advance expresses advance-after-durable-ingestion exactly and stays
sqlx-native. The streaming protocol is a latency refinement, deferred until measured to matter. The
publication filters to `trx_line` inserts only.

**Delivery contract: at-least-once, idempotent ingestion.** The sequence is peek (non-consuming) →
apply the batch in one transaction (settlement-row locks, then recost floors + backpressure counters +
dirty marks) → advance the cursor. The locks make the apply wait for a pass that is about to publish a
new frontier. Without them the floor comparison reads the old frontier, and an event that commits while
the pass settles is never costed. A crash between apply and advance re-delivers the batch harmlessly: re-marking a pool dirty
and re-taking a guarded floor minimum are both no-ops. The one non-idempotent effect is the
backpressure counter bump, which over-counts in the conservative direction (an early engage, never a
missed one) and is wiped by the engine's exact-count reset at the next settle.

**The cursor is the delivery cursor (D8-B, advance-on-ingestion).** `confirmed_flush_lsn` means
*delivered and durably applied to the dirty-set*, not merely decoded. The **dirty-set is the
crash-recovery boundary** — a crash re-drains the dirty-set, not the slot. Empty batches still advance
to a pre-peek anchor (the WAL flush position, which is the limit of what a peek reads), so unpublished WAL from other tables or databases never inflates G1.

**Two gauges, deliberately separate.** G1 (`feed_lag`) is cursor/ingestion lag and the WAL-retention
signal; G2 (`recalc_pool_lag`, `recalc_queue_depth`) is valuation staleness, per pool. They are coupled
but have distinct remediation axes — feed/WAL health versus recalc throughput — and conflating them is
the failure mode the single-gauge alternative would have shipped. The soak demonstrates the separation
directly: pausing the workers climbs G2 while G1 stays flat; pausing the feed climbs G1 while G2 goes
quiet.

**Single-consumer posture.** A logical slot has one cursor, so exactly one consumer process owns it.
Concurrency lives in the recalc workers draining the dirty-set.

### 6.1 Slot loss is an operational state, not a theoretical one

`max_slot_wal_keep_size` deliberately permits the cluster to invalidate the slot rather than let an
abandoned consumer pin WAL without bound. That is the right trade, and it makes slot loss real: the
consumer's `ensure_slot` would otherwise recreate the slot at the *current* WAL position, silently
skipping every event decodable in the gap. Those events never lower a floor and never mark their pool
dirty, so they are never re-folded — the one failure mode the loud-alarm posture cannot catch, because
the alarm only fires if the event is eventually delivered.

- **Detection (`0026`).** `feed_slot_health` is an **always-one-row** view, so slot absence is a
  *value* rather than an empty result set. It exposes `wal_status` and
  `invalidation_reason`, reduced to a single `unhealthy` boolean, and matches the slot by name **and
  database and slot type**, since slot names are cluster-global on a shared cluster. `active` is
  deliberately excluded: the peek/advance interface holds the slot only during a tick, so a healthy
  feed reads `active = false` between ticks. The slot name is fixed rather than environment-
  configurable: a renamed slot would evade both this gauge and the close gate's currency leg.
- **Terminal failure.** `FeedError::SlotLost` exits the consumer loudly instead of retrying a peek
  that cannot succeed.
- **Recovery (`0028`).** `ledger_feed_reseed()` rebuilds the dirty set from durable state, and is
  called on demand and by the consumer whenever a slot is created over a database that already holds
  events — a slot that was lost, or one that never ran while events accumulated, which is the same
  hole. Its scope is **every FIFO, LIFO and WAC pool with physical activity**, a deliberate superset of "pools
  whose tail extends past the frontier": a backdate below the frontier does not extend the tail, and a
  lost slot is exactly the situation in which we cannot know what went missing. Pools whose history is
  not contradicted simply re-derive the same numbers and write nothing. Ordering matches the feed's
  own apply — **floors before marks**, as separate statements — because the mark is what guarantees a
  future pass. The consumer records the debt in `feed_reseed_pending` before it creates the slot and
  clears it in the reseed transaction, so a failed reseed runs again on the next start. The flag holds
  no stream position.
- **A floor marks "must re-fold"; the replay does not start at the floor.** A floor makes a full replay, from the
  first entry or from the saved stock at the closed frontier (§5.1f). The engine compares the floor only with the time
  of that stock: an earlier floor makes the replay start at the first entry. The reseed sets the floor at the first
  entry, so it always compares the closed costs. A floor does not protect a closed
  period; that protection comes from the settlement guard plus the escalation contract in §7.3.

**Ordering and prerequisites.** Start the feed **before** load: a logical slot only decodes WAL
written after it exists, so events committed before its first run are never *delivered*. Starting late
is recoverable but not free — the consumer detects a slot created over a database that already holds
events and reseeds every FIFO, LIFO and WAC pool for a full opening re-fold (Recovery, above). `run-feed.sh`
documents both. The cluster settings the design depends
on — `wal_level = logical`, `max_slot_wal_keep_size`, and a UTC cluster timezone — each fail *open*
(the system keeps running and quietly stops being correct) and a container rebuild drops values set with `ALTER SYSTEM`,
so `db/postgresql.conf` sets them and `scripts/check-cluster-prereqs.sh` verifies them.

**The residual gap is accepted, not closed.** A slot dropped and re-created past an undelivered gap
reads perfectly current: a fresh cursor satisfies the §7 feed-currency leg, so the close gate cannot
distinguish it from a healthy feed. Recovery is what surfaces the resulting divergence, and reopen (§7.5)
is what repairs it — recorded as an **escalation path** (§7), not an unfinished defect.

## 7. Close

`ledger_close_period(period_id, actor, force)` takes two or more calls, and each call is one transaction. The caller calls
again while the report has the state `closing`. The field `step` names the step that ended a call. The mid-period
journal holds estimates for FIFO, LIFO and WAC, and the engine's authoritative valuation lands continuously, so close
is a **consistency gate plus a finalize stamp** — not an adjustment storm.

The period boundary convention is used identically by the admission guards, the gate, and the sweep: a
period covers `posted_at ∈ [start_date, end_date + 1)`, with the bounds pinned to UTC (`0024`).

### 7.1 The steps

Owner decision, `acct-1vur.18`: first the period becomes pending close, then the close posts the queue, and then it closes.

**Pending close (`step: pending`).** The first call changes the period from `open` to `closing` and ends. From then on, no
caller can submit an entry with a date in or before the period. This applies to the direct path, to `ledger_inbox` and to a
change of a standard cost (`PeriodClosing:`, SQLSTATE `55000`, `0046`). The next period takes entries. A caller can be
in the middle of a save at that moment, and its entry passed the test while the period was open. So the change waits
for the sentinel `(32022, 0)`, which every such save holds until its commit. The call ends there because other sessions
see the new state only after the commit.

**The queue (`step: queue`).** The next call posts every pending entry of `ledger_inbox` with a date up to the period end.
It waits for the entries that a worker has in hand. It goes round again while a round posts something, because a
receipt can make a waiting specific unit possible. No entry can follow, so this is every entry of the period. If it
posted something, the call ends with the state `closing`, because the feed must deliver the new entries first.

**When a person is needed, the period goes back to `open`.** Otherwise the block also stops the correction. These are the
cases, and `force` changes none of them:

- an entry of the queue that failed or still waits (`not_posted` lists it)
- negative stock at the period end
- a halted pool
- a circle of transfers that the engine recorded
- any error in the last steps, which the report gives in `error`. A lock conflict is not such an error. It is raised, and
  the caller calls again.

A lag of the feed or of the engine leaves the period `closing`. `ledger_cancel_close(period_id)` stops a pending close. A
period cannot go from `open` to `closed` directly, because that skips the queue.

A call for a `closing` period with an empty queue does the phases below.

**1. Closer mutex.** Advisory `(32021, 0)` exclusive serializes every close and every reopen (§7.5). Re-closing
a closed period returns an `already_closed` no-op report — close is idempotent. **Periods close in
`start_date` order**: an earlier still-open period fails loud, because closing out of order would let a
backdate into that earlier period re-cost this one's depletions and wedge the engine against the
settlement guard.

**2. The gate.** Four arms, all reported:

- **Drain (G2a, period-scoped).** Over FIFO, LIFO and WAC pools with physical activity at or before the period
  end: no unsettled physical event ≤ end-of-period, no recost floor ≤ end-of-period, and no pool that stopped
  at a circle of transfers (§5.1d). The report lists the stopped pools in `gate.circles`.
- **Feed currency (`0020`).** A present, non-invalidated `ledger_feed` slot **for this database** —
  matched on name, database, and slot type, since slot names are cluster-global — whose
  `confirmed_flush_lsn` has reached a WAL position captured at gate entry. Under D8-B that cursor is
  the delivered-and-applied position, so reaching it means every event committed before this close is
  in the dirty set. `close_gate_config.feed_required` (default `TRUE`) governs; `FALSE` waives the leg
  for feedless fixtures. It is a **stored policy rather than a call argument** deliberately: the waiver
  should be a visible, auditable property of the database, not a flag a caller passes by habit.
  **Force does not bypass this arm** — a forced close still returns the gate-fail report, and the period
  stays `closing`.
- **Halt.** Any pool carrying an unresolved escalation (§7.3) fails the gate by name. **Force does not
  bypass this arm either**; the fold force promises to pay is exactly the one that is blocked.

- **Negative inventory (owner decision, `acct-1vur.14`).** A period cannot close while any pool, of any
  method, has a negative quantity at the period end. The quantity is the sum of the physical lines up
  to the period end, not the aggregate, because a next-period receipt can hide the shortage. The
  report names each pool and its quantity in `gate.negative`. The operator posts the missing receipt
  or corrects the issue. **Force does not bypass this arm.** The close reads it again under the fence
  and aborts with `NegativeInventory:` (SQLSTATE `55000`) if an issue landed during the sweep. This
  arm is what makes §5.1a safe: every issue in a closed period has its final cost, so a later receipt
  never changes one.

So **three of the four arms are force-proof**, and only the drain arm yields. `0020`'s header calls the
feed leg "the only non-bypassable arm" — true when written, before the halt arm existed; that
migration is applied and therefore immutable, so this section is the authority, as §4.1 is for `0006`.

A gate failure returns the per-pool lag plus the G2b gross-value magnitude, so no
forced close is ever silent about the size of the move it would emit.

**3. Drain and sweep.** **Force never skips the fold** — it pays the remainder synchronously, because
an estimate must not get into a closed period. It waives only the drain arm's refusal; the
feed-currency and halt arms stand regardless. Each gate-scoped pool is
claimed by its queue row (waiting out workers), its aggregate row locked — every hot-path FIFO, LIFO and WAC
statement touches the aggregate first, so no physical event can commit on a swept pool until this
transaction resolves — drained to stream head, then trued: `value_sum := Σ open-layer value − open
shortage value` in one statement whose `RETURNING old` yields the residue. The shortage term covers a
next-period issue that is still short. All values are exact (§3.4), so the residue is 0 unless the book value is
wrong. One known case is a period that closed without an undelivered entry: its second close posts the opposite
amount (§7.5). A nonzero residue posts as a single zero-qty
`cost_adjustment_line` + `posting_line` against `variance_acct` (NULL ⇒ `MissingVarianceAccount`, fail
loud; §4.1), dated in the last instant of the period. A WAC pool has no residue (§5.1b), but an
adjustment that no stock can carry aborts the close (§5.1c). A circle of transfers also aborts it (§5.1d). If a
drain changes the cost of a shipment, the receiving pools are unfinished again, and the close drains them in the
next round. All rounds run before the fence. The sweep drains to head even when the period-scoped gate passed, because the residue is
only defined at full settlement.

**4. Fence, check, stamp.** The close takes advisory `(32022, 0)` exclusive, the **global sentinel** that every
physical insert holds the shared side of, and then `(32022, period_id)`. The sentinel is always first. The other order
deadlocks an inserter that holds shared `(32022, P)` against a closer that holds the sentinel. The fence waits for the
inserts under way and blocks new ones. Under the fence, the close checks three things:

- No event came into the period since the gate. The close compares the number of events.
- Every pool in the scope of the gate is swept and clean.
- No pool is negative at the period end.

If a check fails, the close ends with an error and writes nothing. It does not sweep again, because the feed did not
deliver the new event yet. The pending close already refuses the entries of every caller, so these checks find only a
line that did not come through an entry point. Then the close stamps `closed_at`, `closed_by` and `state → closed`,
and commits.

Finalize is **stamp-only**: the finalized valuation *is* the max-generation `cost_settlement` row per
in-period depletion. Nothing is rewritten at close.

### 7.2 Admission: what closed actually forbids

Closed-period immutability is a **schema invariant, not API discipline** (**D13**) — seven mechanisms:
six declarative `BEFORE` trigger sets (`0017`/`0022`/`0030`/`0033`/`0043` on INSERT, `0023` on UPDATE/DELETE)
plus two table constraints (`0021`), rather than checks in the entry points:

- **Coverage (`0017`).** No physical `trx_line`, and no `cost_settlement` for a depletion, may land
  inside a closed period. `cost_adjustment_line` rows are exempt: they are the engine's own output,
  stamped `now()`, excluded from replay and gauges, and their valuation invariant is keyed by the
  *depletion's* `posted_at`, which the settlement guard covers. Their journal rows carry the accounting
  date, and `0033` rejects one at or before the frontier.
- **The monotonic frontier (`0022`).** Coverage has holes — dates before the first period, and gaps
  between periods, which `0021` deliberately permits. So admission is reframed: once any period is
  closed, **nothing physical may land at or before `max(end_date) FILTER (state = 'closed')`**,
  covered or not. `closing` does not raise the frontier, but callers cannot submit into that period (§7.1). The frontier is what makes gaps safe, which
  is why abutment is not required.
- **Structural integrity (`0021`).** Inverted bounds would make a period cover nothing — silently
  disabling its guards — and overlapping periods would let one date be simultaneously frozen and
  appendable. Both are constraints (a `CHECK` and a GiST `EXCLUDE`), because there is no
  period-creation function to put a check in.
- **New periods (`0043`).** No new period can start at or before the frontier, in any state. An open period there
  can take no entry, and the date order of the closes makes every later close fail. A period that is created closed
  there changes the average ranges of closed dates (§5.1c). The guard takes the shared side of `(32021, 0)`, so a
  new period and a close, or a reopen, wait for each other. The sentinel fence is not enough, because a close reads
  the order of the periods before it takes the fence. An operator who needs such a period reopens the later periods
  first (§7.5).
- **Isolation (`0030`).** The guards take the sentinel lock and then read `accounting_period`, which
  needs a snapshot taken after the lock. Inserts, recalc passes and closes above READ COMMITTED are
  rejected, because their snapshot can predate a close. The same applies to every other rule that searches after
  a lock (`0048`, `0049`): a change of a pool, of a stock unit, of an average cost range or of a period, the
  deletion of an item, and a queue entry that is tried again.
- **Correction dates (`0033`).** No journal row of a cost correction may be dated at or before the
  frontier. See §3a.
- **Append-only (`0023`).** `UPDATE`/`DELETE` are rejected on `trx_line`, `posting_line`,
  `cost_settlement`, `cost_layer_consumption` (`AppendOnly:`, SQLSTATE `55006`), and
  `accounting_period` transitions are confined to exactly `open → closing`, `closing → open`,
  `closing → closed`, and the recorded reopen of `0042` (§7.5). Closed rows reject every other update — including audit touch-ups — and deletion,
  because the frontier is monotonic *only* under the close API: a free `closed → open` lowers it wholesale,
  and extending a closed `end_date` swallows unsettled events above it. A consequence kept
  deliberately: open periods' dates are immutable too, also in an update that changes the state (`0043`), since moving `end_date` under an open period
  silently changes what a pending close will sweep. `pool_settlement` and `pool_state` stay exempt —
  they are derived state the engine must rewrite.

`PeriodClosed` is **SQLSTATE 55000** with the `PeriodClosed:` message prefix as its stable identity;
pgrx maps non-enum SQLSTATEs to `XX000`, so the parent repo's `P00xx` convention cannot cross the SPI
seam.

**The fence's accepted cost.** All physical inserts wait for the closer from the fence to the commit, and not only
inserts into the closing period. This is the price of a lock for dates that no period covers. The sweep runs before the
fence, so the wait is short. An entry for one pool cannot deadlock with the close, because both take the pool first and
then the sentinel. An entry or a queue batch with several pools can: it holds the sentinel from its first line, and it
waits for a pool that the close holds. Postgres then aborts one of the two (SQLSTATE `40P01`). Nothing wrong is stored,
and the caller repeats the call.

### 7.3 When a close is discovered to have been wrong: the escalation contract

Everything above assumes the close saw every event. §6.1 describes the one case where it may not have:
a slot dropped and re-created past an undelivered gap reads current, so the feed-currency leg passes.
Recovery then re-folds the pool from opening and can discover that a **closed period was valued over
events that were never delivered**.

**The decision (convergence Q8, "Q8 RESOLVED"): correctness over liveness — the guard keeps failing
loud.** Two alternatives were explicitly declined: filtering the generation write set so closed periods
are final by construction (which silently keeps a known-wrong valuation), and gating the close on a
"reseed pending" flag (which narrows the window without closing it). A closed-period divergence is an
**operator-escalation event**, never a silently-accepted wrong number.

What that means concretely:

- **Detection precedes the write**, so nothing lands half-applied. The pass records the escalation,
  writes no generation, and the pool stops being claimed. Detection mirrors **both** arms of the
  settlement guard — coverage *and* the monotonic frontier — because a detector narrower than the
  guard merely converts a named escalation into a raw SQLSTATE.
- **The state is durable and legible.** `recalc_escalation` names the pool, the closed period (NULL
  when the divergence is against the frontier in an uncovered range), an exemplar depletion, both
  costs, whether the depletion had ever been authoritatively costed, and the pool's whole exposure
  (diverging depletion count and total value divergence). The `recalc_escalations` view renders an
  operator message with the remedy in it. A partial unique index keeps **one open escalation per
  pool** while allowing a pool to escalate again after a repair — keying on `pool_id` alone would make
  the surface one-shot for all time, which is the silent state this mechanism exists to abolish.
- **The gauges refuse to read green.** The halted pool **keeps** its `recalc_queue` row — deleting it
  would break the "floor set ⇒ queue row" invariant and, worse, make the dirty-set depth and per-pool
  staleness gauges read *engine at rest* for a permanently un-costed pool. `claim_next` skips halted
  pools instead, which is what actually stops the spin, and both registered gauges carry the halt
  explicitly (`halted_pools`, `halted_by_closed_period`).
- **`ledger_settle_pool` refuses.** It would otherwise answer `settled: true` for a pool that did
  nothing — the likeliest operator reaction to a stuck pool. The refusal lives in `claim_pool`, the
  choke point that `settle_pool` and the close sweep share.
- **The halt survives restarts.** A restarted worker re-reads the escalation rather than rediscovering
  the divergence and spinning.
- **A divergence found by the close's own drain aborts the close**, atomically, with the pool,
  exemplar, and remedy in the error text. Because the close is one transaction the escalation row rolls
  back with it — so the facts travel in the error, and the next worker tick records them durably.

**The exit is reopen** (§7.5). Until the operator reopens the period, an escalated pool is halted by design: its
valuation is known to disagree with a frozen period, and no further costing happens on it.

### 7.4 D12 as-built: forced-close cost

A forced close drains **every gate-scoped pool synchronously and without bound** inside the close
transaction. That is the honest as-built shape, and it is the coherent one — force means paying the
fold, and a partial payment is not a fold. Its **sizing** (a bounded-burst variant, or a policy for
how large a move an operator should accept in one close) is deliberately unresolved and gated on the
`acct-63qs.6` baseline, per the Q3a bounds in §9. The close report's per-pool lag and G2b gross value
exist so the operator sees that number *before* forcing.

### 7.5 Reopen

Owner decision of 2027-01-01, `acct-1vur.9`. This resolves **D14**.

`ledger_reopen_period(period_id, actor, reason)` changes a closed period back to `open`. An operator uses it in two
cases. A late discovery changes the cost of a closed period (§7.3), or a document of that period is missing.

- **Latest first.** If a later period is closed, the reopen fails with `PeriodReopen:` (SQLSTATE `55000`) and names the
  latest closed period. A correction keeps the date of its issue (§3a), and it can change the cost of every later
  issue, so no later period can stay closed. The operator reopens one period at a time and closes them again in date
  order. Dynamics 365 inventory close and ERPNext have the same rule. Business Central and NetSuite reopen the later
  periods automatically. The owner declined that, because one call can open many reported months.
- **A record for each reopen.** `accounting_period_reopening` holds the actor, the reason, the time and the close that
  the reopen undoes. It is append-only. The ledger does not decide who can reopen (`acct-gtp7.6`).
- **The database enforces both rules.** The transition guard permits `closed → open` only with a record of exactly
  this close, and only for the latest closed period. So a direct `UPDATE` fails.
- **Halted pools restart.** The reopen resolves each escalation whose named issue is now after the frontier. An
  escalation from an earlier closed period stays, and the report lists it in `halted`.
- **The saved stock goes.** The reopen deletes each saved stock (§5.1f) from after the periods that stay closed.
- **No cost changes in the reopen itself.** The engine recalculates the pools, and the next close runs all its gates
  again. If the first close posted a residue because an entry was missing, the next close posts the opposite amount.
  A reopened period accepts new entries like any open period.

A close and a reopen share one lock. With a lock for each period, a close of July could read that June is closed while
a reopen of June commits, and July then closes over an open June. A reopen also waits for the running recalculation
passes, because a pass that still sees the closed period can halt its pool. Above READ COMMITTED, a reopen fails.

## 8. Testing estate

Thirty test binaries, all against `poc_v3_2`. **One test run in flight at a time** — they share the
database.

| Layer | Coverage |
|---|---|
| Acceptance — core (`ledger-direct`) | `acceptance_direct_methods`, `acceptance_staging_drain`, `acceptance_recalc_engine` (14 cases), `acceptance_recalc_stale_claim` (two deterministic multi-session interleavings), `acceptance_recalc_backpressure` (7 cases), `acceptance_close_period` (20 cases), `acceptance_average_range` (9 cases), `acceptance_transfer` (11 cases), `acceptance_standard_cost` (11 cases), `acceptance_receipt_value` (4 cases), `acceptance_reopen_period` (5 cases), `acceptance_repeated_entry` (5 cases), `acceptance_late_entry_wait` (9 cases), `acceptance_closed_state` (6 cases) |
| Acceptance — hardening (`ledger-direct`) | `acceptance_period_admission` (11 cases: overlap/inversion rejected, no new period at or before the frontier, gaps allowed, both uncovered-date holes closed, the frontier tracking the greatest closed `end_date`, and a two-session interleaving pinning the sentinel interlock), `acceptance_append_only` (6), `acceptance_timezone_independence`, `acceptance_posted_at_contract` (5), `acceptance_slot_recovery` |
| Acceptance (`ledger-feed`) | `acceptance_feed_ingest` (10 cases) |
| Property | `property_ledger_submit_trx`, `property_ledger_staging_drain` (100-case drain-vs-direct equivalence), `property_recalc_engine` (**R1–R13**), `property_close_period` (**C1–C14**), `property_average_range` (**A1–A4**), `property_transfer` (**X1–X6**), `property_standard_cost` (**S1–S4**), `property_backpressure`, `property_feed_ingest` |
| At scale | `ledger-bench soak` (whole architecture concurrently, then quiesce → verify → close → immutability probes), `ledger-bench verify` (**V1–V7** conservation + at-quiesce oracle equivalence + the drift distribution), `scripts/soak.sh`, `scripts/slo-sweep.sh` |

**The correctness anchor** is unchanged from the PoC line: the engine's output is validated equal to a
**full-opening strict replay** — an independent reference walk sharing only `banker_div`. Every
scheduler, checkpoint, and cadence optimization is measured against that replay, at unit scale in
`property_recalc_engine` R1 and at scale in `verify` V3/V4.

**Workload knobs that matter.** A constant-cost seed measures nothing: the harness carries a
receipt-cost-volatility knob (`low`/`med`/`high`/`trend`) and a backdated-event injector
(`--backdate-pct`, `--backdate-window-secs`) that makes business order diverge from commit order at a
controlled rate — the exact R-2 breaking input. `--pause-workers` / `--pause-feed` demonstrate the
two-gauge separation.

**Two at-scale findings the small-case nets could not reach** are recorded in `bench/soak-results.md`:
the re-cost write amplification that filled a disk (§4 — which motivated backpressure and remains the
open write-amplification axis, `acct-m0ab`), and a generation-collision wedge in
`cost_layer_consumption` (§5, fixed with a deterministic two-session regression test).

## 9. Bounds and posture

**Q3a — the ratified posture, with bounds.** Alt C is ratified: the hot path never assigns the final cost of a
layer-tracked method, and posts a temporary cost only (§5.4); recalc is the sole costing engine for them; STD and specific remain
**final on the hot path** for *cost*; a WAC issue posts an estimate that recalc makes final (owner
amendment of 2027-01-01, §5.1b); close is a consistency gate plus a finalize stamp; force drains,
never bypasses. Ratification is **with bounds**, to be specified during hardening (natural home
`acct-63qs.6`): a recalc-lag SLO expressed on the G2 gauges, a close-cadence policy, and a sized
forced-close cost.

**These bounds bound *wrongness-exposure*, not throughput.** That is the substance of the Q13
amendment: how stale or provisional a mid-period cost may get is a **product** bound, in scope for this
spec, and §5a is the interface rule it constrains. The numbers are filled from the gated `acct-63qs.6`
baseline, not chosen up front. No TPS target exists or is wanted.

**Q3b — quantity is flagged, never gated.** The ledger does not reject on quantity; a negative
on-hand is recorded and surfaced rather than refused. Gating is a document/seam concern, not a ledger
concern. The period close is the one place that refuses a negative quantity (§7.1). It refuses the
close, never the physical event.

No method checks the stock before it posts (`acct-zrju.3`). The view `negative_pools` lists every pool with negative
stock. A specific unit is the one exception, because only its own receipt has its cost (§3.1).

**Q4 — substrate.** Harden on the built pgrx artifact. `ledger_direct` is **shmem-free** and requires
no `shared_preload_libraries` entry; `ledger_feed` is an ordinary client of the logical-decoding SQL
interface. The substrate decision reopens only on **named triggers**: error-identity failure at the SPI
seam, PG-major-version friction, or upgrade-path cost. Absent one of those, do not reopen it.

**Q7 — currency.** The costing plane stays **single-currency as built**. Documents convert FX *before*
submitting inventory facts; the conversion contract at that seam is `acct-476a.3`'s currency half. Do
not re-import the parent repo's per-currency pools — that shape was a TigerBeetle-parity artifact and
carrying it here would re-import the parity tax the whole line exists to avoid.

## 10. Out of scope

- **App-tier partitioned consumer (E)** — structurally *enabled*, not instantiated. The staging-table
  pivot already reached its endpoint (Postgres as storage, ordinary drain); the only residual is where
  the committer loop runs (in-process versus a sharded worker fleet keyed by `hash(pool_id) % N`), a
  deployment choice that is additive later, not a substrate rewrite. Committer count and batch size are
  the scale knobs — the soak saturates the staging path at ≈450/s with two committers at batch 25, and
  the useful direction is same-pool batching, not bigger mixed batches.
- **TigerBeetle split (F)** — recorded and **rejected**. The alt-C insert-only path recovers TB's
  load-bearing write-path property inside a single datastore; the parent repo's Postgres-native,
  no-TB-parity direction stands.
- **Multi-currency** (Q7 fixes the seam instead), multi-tenant
  isolation, webhook delivery.
- **Retention/pruning** of drained `ledger_inbox` rows and of superseded settlement generations —
  operational follow-ups (`acct-m0ab`).

---

## Appendix A — resolved design questions

The six questions the skeleton left open are resolved; each was settled in implementation and is
recorded here with its source.

| # | Question | Resolution | Where it lives |
|---|---|---|---|
| 1 | Recalc transport | `pgoutput` over the **SQL** logical-decoding interface (peek + explicit advance); streaming protocol deferred as a latency refinement | §6; `ledger-feed/src/consumer.rs`; migration `0013` |
| 2 | Worker model | **Continuous** default; all three shapes coexist as one engine — continuous `ledger_recalc_step` loops, on-demand `ledger_settle_pool`, periodic close. Worker count is **D10**: default 4 | §5.1, §7; `scripts/run-recalc.sh` |
| 3 | Cadence + backpressure bound | Continuous drain; bounds **200 / 20** in `recalc_backpressure_config` — off with wide headroom in a healthy system (peak 6 unsettled per pool), engaging within tens of seconds under a stalled engine | §5.3; migration `0018`; soak §8 |
| 4 | Materialization granularity | **Full layer-row materialization** at `pool_state.layer_id > 0` — the checkpoint that makes the steady-state pass O(new events) | §5.1 step 4; migration `0003` |
| 5 | Cross-pool scheduler | **Claim-driven** `SKIP LOCKED`, oldest-mark-first, with re-stamp-to-back anti-starvation | §5.1 steps 1 and 6; migration `0012` |
| 6 | Idempotency contract | **Generation-delta (Model 1)**: zero-delta passes write nothing and do not bump; a genuine re-cost posts exactly the inter-generation delta | §5.2; migration `0009`; `property_recalc_engine` R5 |

## Appendix B — generation counter overflow: a non-issue

`recalc_generation` appears on `pool_settlement`, `cost_settlement`, and `cost_layer_consumption`, all
`BIGINT`. The counter is per pool and is bumped **at most once per pass that actually wrote** —
zero-delta passes leave it untouched.

The arithmetic: `BIGINT` tops out at 9.22 × 10¹⁸. The headline soak ran 15 046 passes across 300 pools
in 90 s — an upper bound of ~0.56 generation bumps per second per pool, assuming every pass wrote
(most did not). At a sustained **1 bump/second/pool**, roughly double the measured rate and far above
any plausible steady state, exhausting the counter takes on the order of 10¹¹ years. Even at an
absurd 10⁶ bumps/second/pool — physically unreachable, since each bump is a committed transaction —
it takes ~10⁵ years.

No wraparound handling, no counter reset, and no migration to a wider type is warranted. The real cost
of high generation counts is **storage**, not overflow: `cost_settlement` and `cost_layer_consumption`
are append-only per generation, so re-cost-heavy workloads grow them without bound. That is the write
amplification measured in soak §4 and tracked as `acct-m0ab`, and it is a retention question.
