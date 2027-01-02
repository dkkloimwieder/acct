# ledger-v3.2 — cost-ledger implementation of the surviving architecture

Implements the architecture that **survived the design-v3.1 §18 decision gate** (2026-07-08). This is
not another PoC "path" — it is the consolidation of the decided pieces into a buildable system, with the
**recalc/close engine** (deferred throughout v3.1, §7/§13) as its hard core.

Spec: [`../design_research/design-v3.2.md`](../design_research/design-v3.2.md) (the skeleton + section
outline) plus the five recalc-engine design notes
[`design-v3.2-recalc-a…e.md`](../design_research/). The decided inputs are consolidated **by reference**
from design-v3.1 §16 (posture) / §17 (feed) / §18 (gate) / §19 (recalc risk) / §20 (alternatives) / §3.7
(wire contract) — settled at the gate, not re-litigated here.

## The surviving architecture (design-v3.1 §18)

- **Hot path** — single-statement **direct** (SPIKE-B: one commutative `UPDATE … WHERE qty − Δ >= 0`,
  `RETURNING old.unit_cost`) for the aggregate paths + a **staging-table outbox** drained by
  `SELECT … FOR UPDATE SKIP LOCKED` committers (SPIKE-A) where batching/coalescing is wanted. Replaces
  v3.1's §6 shmem router/committer stack wholesale.
- **Posture** — everything-provisional (alt C, §16): the hot path posts an estimate and never a final FIFO or
  LIFO cost; it appends the physical event and fires the commutative aggregate; quantity is a **flagged running signal**
  (negative allowed, not rejected).
- **Feed** — a logical-decoding replication slot (§17), commit-ordered, `confirmed_flush_lsn`-cursored.
- **Wire contract** (§3.7) — callers send inventory facts only (`pool_id, line_type, qty`, and the total `value` of a receipt);
  the ledger resolves debit/credit/variance accounts from `posting_account_map`.
- **Recalc = the sole costing engine** (the hard core): (a) per-pool strict layer-walk + R-1
  chronological re-sort + R-2 backdated re-cost, (b) cross-pool claim-driven scheduler +
  incremental-from-checkpoint materialization, (c) cadence/backlog control + two-gauge detection,
  (d) recalc state schema + generation-delta idempotency, (e) close-time finalize.

## Relationship to ledger-v3.1

`poc/ledger-v3.1/` (DB `poc_v3_1`, the shmem `ledger_routed_c` preload) is the **frozen, characterized
reference — do not modify**. v3.2 is a fresh build on a new database (`poc_v3_2`); it is not a
copy-and-tweak of v3.1 (the design deletes the shmem routed stack and changes the schema). The shmem
routed stack is **superseded**; its physical deletion is tracked separately as **acct-uena**.

## Correctness anchor

The whole recalc engine's correctness reduces to child (a)'s **full-opening replay**, which *is* the
acct-0at4.7 strict-FIFO/LIFO replay oracle (`../ledger-v3.1/bench/replay-oracle*`). Every scheduler /
checkpoint / cadence optimization across (b)–(e) is validated equal to that replay. Reuse the oracle as
the golden reference; reuse the architecture-agnostic survivors acct-0at4.4 (sequential reference), .5
(conservation sweep), .8 (open-loop load/SLO).

## Intended build order (to be filed as the v3.2 implementation epic)

1. **Schema** — alt-C base (drop the hot-path cost leg; qty flagged/negative-allowed), `posting_account_map`
   wiring, `trx_line.posted_at` denormalization + `(pool_id, posted_at, id)` index (D1), recalc tables
   (`cost_layer_consumption`, `pool_settlement`, `cost_settlement`), `cost_adjustment` enums + sequence (d).
2. **Hot path** — single-statement direct (SPIKE-B) + staging-table outbox + `SKIP LOCKED` committers
   (SPIKE-A); inventory-facts-only SPI + ledger-side account resolution (§3.7 / §4).
3. **Feed** — logical-decoding slot consumer (`pgoutput` to start), dirty-set population, advance-on-ingestion
   cursor (D8, two-gauge).
4. **Recalc engine** — strict `fifo.rs`/`lifo.rs` (a), claim-driven workers + incremental-from-checkpoint
   (b), cadence/backpressure + G1/G2 detection (c).
5. **Close** — `close_period` gate + variance-into-empty-pool sweep + immutable finalize + `settle_pool` SPI (e).
6. **Testing** — reuse acct-0at4.4/.5/.7/.8; add recalc-vs-strict-replay + cadence-vs-load soak + the
   receipt-cost-volatility and backdated-event knobs the oracle flagged missing (§2a/§2c).

## Status

**DESIGN COMPLETE** (the design-v3.2* notes; epic acct-q1oj closed 2026-07-10). Implementation epic:
**acct-qm7o** (six phase children mirroring the build order above).

**Phase 1 (schema, acct-qm7o.1) SHIPPED**: Cargo workspace with `ledger-core` (carried over from v3.1
minus the provisional hot-path dispatcher; FIFO/LIFO remain fail-loud stubs until the recalc engine),
nine migrations under `db/migrations/` (alt-C base with no aggregate qty/value CHECKs and no
`pool_lock`; `posting_account_map`; `trx_line.posted_at` denorm + `(pool_id, posted_at, id)` index;
`cost_adjustment` enum labels + sequence; `cost_layer_consumption` / `pool_settlement` /
`cost_settlement`), database `poc_v3_2` created and migrated. Migration-time decisions: **D5** no
separate `(pool_id, id)` index (the R-1 composite subsumes it), **D7** distinct `cost_adjustment`
posting_event_type. **D6** rides with the recalc engine phase. Remaining residual decisions D8–D14 are
per-note and operational.

**Phase 2 (hot path, acct-qm7o.2) SHIPPED**: the `ledger_direct` pgrx extension (crate
`ledger-direct`) with `ledger_submit_trx` — inventory-facts-only wire contract
(§3.7/§4), per-method dispatch: WAC via the SPIKE-B commutative CTEs (running average
via `RETURNING old`, cost leg posted), FIFO/LIFO via alt-C appends (no gate, flagged negative
aggregates, observed cost on the line, journal rows since acct-zrju.7), STD/specific via ledger-core (`plan_apply` under
pool-row locks — the `pool` row is the per-pool mutex; no `pool_lock` table). Mixed-method multi-line
submissions use a two-tier lock order (core pool-row locks before commutative tuple locks, each tier
ascending) — deadlock-free by construction. Plus `ledger_staging_drain` (SPIKE-A): `ledger_inbox`
migration, `FOR UPDATE SKIP LOCKED` claims, per-submission subtransaction failure isolation. Migrations
0010 (`banker_div` in SQL) + 0011 (`ledger_inbox`). Tests: 2 acceptance + 2 property binaries
(`scripts/run-tests.sh`), including a 100-case drain-vs-direct equivalence property.

**Phase 3 (feed, acct-qm7o.3) SHIPPED**: the `ledger-feed` crate — the logical-decoding feed consumer
(design-v3.1 §17 / design-v3.2 §6) implementing recalc-c **D8 advance-on-ingestion**. Transport:
`pgoutput` consumed over the **SQL logical-decoding interface** (`pg_logical_slot_peek_binary_changes`
+ explicit `pg_replication_slot_advance`), not the streaming replication protocol — peek/advance
expresses D8's advance-after-durable-ingestion exactly and stays sqlx-native; the streaming protocol
is a latency refinement deferred until measured to matter (open question 1 stays lean). Contract:
**at-least-once, idempotent ingestion** — peek (non-consuming) → apply batch in one transaction
(dirty marks into `recalc_queue` + guarded-min `recost_floor` lowering on `pool_settlement`) →
advance; a crash between apply and advance re-delivers harmlessly. The dirty-set is the
crash-recovery boundary; the slot's `confirmed_flush_lsn` is the ONLY stream cursor (no watermark
table). Empty batches still advance the cursor to a pre-peek anchor so unpublished WAL (other
tables/databases) never inflates G1. Consumer is method-agnostic (every touched pool is marked;
no-op passes are free per recalc-d D6). Migrations: 0012 (`recalc_queue` — thin `(pool_id,
enqueued_at)`; the recost floor lives solely on `pool_settlement`), 0013 (`ledger_feed` publication,
`publish = 'insert'`; the slot is consumer-created runtime state, not schema), 0014 (gauge views:
`feed_lag` G1, `recalc_queue_depth` G2c, `recalc_pool_lag` G2a/G2b). Cluster prerequisites applied:
`wal_level = logical`, plus `max_slot_wal_keep_size = 4GB` as the dev guardrail against an abandoned
slot pinning WAL. Tests: 1 acceptance + 1 property binary (floor convergence independent of batch
boundaries / crash-redelivery interleaving).

**Phase 4 (recalc engine, acct-qm7o.4) SHIPPED**: the hard core. `ledger_core::strict_fold`
(module `strict`) replaces the MethodMismatch-only stubs — the oracle-equivalent strict layer-walk
(recalc-a §2/§7): per-depletion authoritative cost = banker-rounded weighted average of consumed layers,
per-consumed-layer draws, final open-layer state; the short remainder of an
over-depletion is costed at the depletion's own observed cost until later receipts fill it (design-v3.2 §5.1a). The
`plan_apply` raises MethodMismatch for FIFO, LIFO and WAC — the hot path never runs strict math.
`ledger_recalc_step()` (ledger_direct) is one claim-driven worker tick (recalc-b D9): claims ONE dirty
pool from `recalc_queue` FOR UPDATE SKIP LOCKED (per-pool exclusivity = the claim lock), replays the
physical stream in R-1 `(pool_id, posted_at, id)` order — incremental from the persisted layer
checkpoint at `settled_through` (D2/D4), a full replay on a recost floor (R-2, from the saved stock of design-v3.2 §5.1f
or the first entry) — and writes generation N in the same transaction (recalc-d §5 Model 1): `cost_layer_consumption` +
`cost_settlement` per newly-costed or changed depletion, ONE `cost_adjustment` trx wrapping a
`cost_adjustment_line` + `posting_line` per nonzero delta (routed through the depletion's own
operation pair from `posting_account_map`, swapped to depletion direction; negative delta reverses),
layer materialization, aggregate `value_sum` reconciliation, `pool_settlement` upsert (generation bumped
iff written — no-op passes are free, D6). GL cost-adjustment trxs stamp `posted_at = now()` so their own
feed delivery is a free no-op, never a floor-lowering loop; replay and the 0015 gauge view exclude
`cost_adjustment_line`. Engine↔feed races are closed by protocol: feed applies floors BEFORE marks
(mark evaluated after any block on a settle sees the post-settle queue); engine clears the floor
only-if-unchanged, self-lowers the floor for unscanned mid-pass commits inside the replayed range, and
keeps/re-stamps the queue row when work remains — invariant: floor set ⇒ queue row exists, so
claim-by-queue is complete. Workers: N looping connections (`scripts/run-recalc.sh`, default 4 = D10);
cadence is continuous drain (recalc-c §3). Backpressure (recalc-c §5) shipped separately
(acct-qm7o.7, below). The claim protocol is lock-then-read (acct-qm7o.8): the claim statement
locks ONLY the queue row and the settlement state is read post-lock on a fresh snapshot — every
generation writer commits under that lock, and reading through a join inside the locking statement
surfaces EvalPlanQual-mixed rows (new queue tuple, snapshot-stale generation/floor) under concurrent
requeue; `settle()` additionally clamps the generation write monotonic (`GREATEST`) and the blocking
`claim_pool` re-ensures + retries when a granted lock finds the queue row deleted. Tests:
`acceptance_recalc_engine` (10 cases: costing/linkage/GL directions, D6 idempotency, oracle vignette
A backdate-recost via the real feed loop, loopback no-op, incremental tail, uncovered-at-observed,
non-strict no-op, id tiebreak, rollback re-claim, concurrent workers) + `acceptance_recalc_stale_claim`
(two deterministic multi-session interleavings pinning the claim protocol: a parked claim granted
against a re-stamped queue row must read the sibling's committed generation — never regress it — and
a parked claim waking to a deleted queue row must retry, not error; `pg_stat_activity` lock-wait
polling is the rendezvous) + `property_recalc_engine` (100 random interleavings of
submits/ingests/steps/crash-steps over a random business-date grid, checked against an independent
in-test layer walk: R1 oracle equivalence, R2 layer materialization, R3 exact value reconciliation
(the aggregate equals the open layers less the shortage, and each settlement chain and its journal rows
go from the observed value to the reference value), R4 frontier at rest, R5 idempotency, R6 derivability from consumption rows, R7 method
isolation, R8 generation monotonicity sampled after every op; bounded quiesce = livelock detection).

**Phase 5 (close, acct-qm7o.5) SHIPPED**: close-time finalize (recalc-e). `ledger_close_period(period_id,
actor, force)` is the orchestrated close — one transaction: closer mutex (advisory `(32021, 0)`, which a reopen takes too;
concurrent closers serialize, re-close = `already_closed` no-op; periods close in `start_date` order — an
earlier open period fails loud, since a backdate into it could re-cost this period's depletions and wedge
the engine against the settlement guard), the **recalc-drain gate** (period-scoped G2a over fifo/lifo/wac pools
with activity ≤ end-of-period: no unsettled physical event and no recost floor at/below the period end;
gate-fail without force returns per-pool lag +
the G2b gross value so no forced close is silent), **drain + sweep** (force = drain synchronously, NEVER
skip — an estimate must not get into a closed period; every gate-scoped pool is claimed via its queue
row, its aggregate row locked — every hot-path FL statement touches the aggregate first, so no event can
commit on a swept pool mid-sweep — drained to stream head, then trued: `value_sum := Σ open-layer value`
in one `RETURNING old` statement whose difference, 0 unless the book value is wrong, posts as a zero-qty `cost_adjustment_line` against `posting_account_map.variance_acct`),
then **fence + check + stamp**: advisory `(32022, 0)` and `(32022, period)` exclusive wait for the inserts under way
and block new ones. A new event in the period, a pool that is not clean or a negative pool then ends the close, and
otherwise `closed_at`/`closed_by`/`state = 'closed'` stamps. Finalize is
stamp-only (D13/D14): migration 0017's BEFORE INSERT triggers on `trx_line` (physical lines; the engine's
`cost_adjustment_line` output is exempt) and `cost_settlement` reject anything landing in a closed period —
**PeriodClosed, SQLSTATE 55000** (pgrx's SPI boundary maps non-enum SQLSTATEs to XX000, so the parent
repo's P00xx convention cannot cross it; the `PeriodClosed:` message prefix is the stable identity). The
trigger takes the shared side of the fence and re-reads state after acquiring it, closing every
gate-to-stamp interleaving. Migration 0016 relaxes the `trx_line.qty <> 0` CHECK for zero-qty
`cost_adjustment_line` rows (the sweep's pure value line). `ledger_settle_pool(pool_id)` is the on-demand
shape (recalc-e §7): targeted blocking claim of the pool's queue row + drain to head — the three worker
models (continuous `ledger_recalc_step` loops / on-demand / periodic close) are one engine. The close
report carries `feed_lag_bytes` (G1): the gate reads feed-maintained floor state, so it is only as current
as the slot — the documented premise is a running feed at close; an undelivered backdated straggler
surfaces post-close as a loud settlement-guard reject (G2a/G2c alarm), never a silent mis-valuation.
Tests: `acceptance_close_period` (12 cases: gate block/pass + closing-allows-backdates, idempotent
re-close, concurrent closer serialization, forced synchronous drain with G2b in the report, exact values with
nothing to sweep, the GL direction of a residue, next-period-tail drain on a passing gate,
immutability rejects + next-period flow, guard rails, settle_pool, MissingVarianceAccount fail-loud) +
`property_close_period` (100 random workloads over a two-day grid straddling the period boundary, closed
amid arbitrary unsettled state: C1 completeness, C2 oracle equivalence across the close, C3 sweep
exactness `value_sum == Σ layer value` with no residue, C4 random backdates all
reject, C5 re-close no-op, C6 post-close life with `settle_pool` + prefix stability across the closed
boundary, C7 method isolation).

**Phase 6 (testing, acct-qm7o.6) SHIPPED**: the `ledger-bench` harness — the acct-0at4 survivor oracles
ported v3.2-native plus the two knobs the replay oracle flagged missing. `ledger-bench soak` runs the
whole surviving architecture concurrently in one process (open-loop CO-free load on the direct + staging
paths, the feed consumer, N recalc workers on continuous cadence, the G1/G2 gauge sampler), then
quiesces (bounded — a floor/requeue livelock fails the run), verifies, closes the period unforced, and
probes immutability. The workload carries the **receipt-cost-volatility knob** (`low`/`med`/`high`/`trend`
profiles mirroring the oracle's sweep — a constant-cost seed measures nothing) and the **backdated-event
injector** (`--backdate-pct`/`--backdate-window-secs`: business-order ≠ commit-order at a controlled rate,
the exact R-2 breaking input). `--pause-workers`/`--pause-feed` windows demonstrate the two-gauge
separation (G2 climbs while G1 stays flat, and vice versa). `ledger-bench verify` is the conservation sweep (V1 qty, V2 value reconciliation via the
commit-order fold − settlement deltas − swept residue, V5 structural/posting shape, V6 intent, V7 method
isolation) plus, at quiesce, at-scale oracle equivalence (V3/V4: an independent reference walk sharing
only `banker_div`), and emits the provisional-vs-authoritative drift distribution per method — the
oracle's variance table measured on the live engine. `scripts/soak.sh` and `scripts/slo-sweep.sh`
(throughput-at-SLO ramp, acct-0at4.8 methodology) are the operator entry points; results in
[`bench/soak-results.md`](bench/soak-results.md).

**Backpressure (acct-qm7o.7) SHIPPED**: the recalc-c §5 lever — the deliberate, lazily-engaged
re-coupling that stops the physical (qty) plane running arbitrarily far ahead of authoritative cost on
fifo/lifo/wac pools. Bound metric: per-pool **unsettled-event count**, kept as a cheap counter
(`recalc_backlog.pending_events`, migration 0018) — the FEED increments it at mark time for delivered
physical events of those pools (the engine's `cost_adjustment_line` loopback never counts) and **engages**
(`recalc_backpressure` row) when the post-bump counter reaches the bound; the ENGINE resets the counter
to the exact committed tail above the new frontier at every settle — wiping feed-lag skew, so the
counter never drifts — applies the same bound to its own reset, and **releases** at the low-water mark.
Bounds live in `recalc_backpressure_config` (single row, deletion-guarded; defaults 200/20 — D10
soak-output tunables, calibrated ~3× the observed healthy global max). Throttling is
**reject-at-admission on both paths** with SQLSTATE 53400: `ledger_submit_trx` probes the throttled
set pre-write (the probe against the normally-empty PK is both the design's cheap global flag and the
per-pool consult — one empty-index lookup in the common case, alt-C's read-free property preserved),
and a BEFORE INSERT trigger gates raw `ledger_inbox` enqueues (fail-open on malformed payloads — the
gate is admission control, not validation); `ledger_staging_drain` applies already-admitted envelopes
unchecked (admitted work is never retroactively failed). Zero-qty lines don't count as appends;
std/specific pools never enter the lever (guarded locally at both the feed counter and the engine
engage); a close or `settle_pool` on a throttled pool auto-releases via its settles. The feed's apply
order is load-bearing — floors → counter bumps → marks — because the mark is what guarantees a future
engine pass: a pass can settle events whose delivery is still in flight, and the late bump then lands
its stale counts on top of the pass's committed reset; the trailing mark re-creates the queue row that
pass deleted, so the guaranteed follow-up pass wipes the residue and releases any spurious engage
(marks-first would leave a permanently throttled pool with an empty tail). Row-lock order shared by
every writer: `pool_settlement` → `recalc_backlog` → `recalc_backpressure`, multi-pool writers
ascending by pool id (matching the close sweep, so the two multi-pool lock accumulators cannot
cross-lock); the engine's counter write sits at the pass tail so a feed increment blocks at most for
the settle-to-commit window in worker shape (a close sweep holds it for the close transaction — the
same pre-existing exposure class as its `pool_settlement` holds), and the standalone feed loop retries
an errored tick instead of dying (deadlock-victim resilience). Gauges: the soak sampler carries
`bp_throttled_pools` / `bp_max_backlog`, and both load paths classify 53400 as an expected reject
(`rejected_backpressure`). Tests: `acceptance_recalc_backpressure` (7 cases: engage exactly at the
bound + both-path rejects with atomic multi-line rejection, gate-before-write precedence on a repeated
entry, and per-pool granularity; pre-admitted envelopes apply during throttle; settle releases at
low-water; a two-legged parked-pass interleaving pinning the hysteresis band AND the ≤-boundary
release with the exact-tail reset; recalculated-pool scoping + adjustment-loopback exclusion; the engine
engaging on its own at-bound reset in the feed-lag window; and the late-delivery healing interleaving,
red-green validated against the marks-first order) + `property_backpressure` (100 random workloads
over random hysteresis bands checking exact feed accounting, engage completeness, engine-side
hysteresis transitions, admission exactness with zero-residue rejects, scope, and convergence-to-open
at rest) + R9 in `property_recalc_engine` (backpressure stays off under workloads below the bound,
sampled after every op). Scope: the bound is the un-costed tail; backdated floods re-cost settled
history instead of accumulating in it — that axis (soak-results §4's write amplification) stays with
cadence + the close gate.

**Average cost recalculation (acct-1vur.16) SHIPPED**: an average cost issue posts an estimate, and the
engine makes it final. `ledger_core::average_fold` replays the pool in `(posted_at, id)` order, and the pass
posts the difference in value. Migration `0034` adds the values to `cost_settlement`, the average cost
checkpoint to `pool_settlement`, and `recalc_owns(pool_method)`, which defines the pools that the engine
costs. See design-v3.2 §5.1b. Tests: R11 and R12 in `property_recalc_engine`, C10 in
`property_close_period`, B1 to B6 with a wac pool in `property_backpressure`, and new cases in
`acceptance_recalc_engine` and `acceptance_close_period`.

**Period weighted average (acct-zrju.16) SHIPPED**: an item can use one average for each range of N days,
or for the full accounting period. The days count from the start of the period. Migrations `0035` and `0037` add
the configuration `average_cost_range`, and `0035` adds the checkpoint of an open range. Migration `0036` adds the manual adjustment, which revalues a whole range. See design-v3.2 §5.1c.
Tests: `acceptance_average_range`, A1 to A4 in `property_average_range`, and random ranges and adjustments in
`property_recalc_engine` and `property_close_period`.

**Transfers (acct-zrju.15) SHIPPED**: a transfer receipt names its shipment and takes its cost. If the engine
corrects the shipment, it also corrects the receipt. Receipts of one shipment share its exact value, so nothing
stays in transit. If transfers form a circle, the engine stops those pools, and the close reports them. Migrations
`0038` and `0039`. See design-v3.2 §5.1d. Tests: `acceptance_transfer`, X1 to X6 in `property_transfer`, and the
circle search in `ledger-core`.

**Dated standard costs (acct-zrju.11) SHIPPED**: `standard_cost` keeps every standard cost with its start, and an
entry uses the one of its own date. `ledger_change_standard_cost()` starts a new cost at any time in an open period.
It revalues the stock at that time and corrects the later entries. Migration `0040`. See design-v3.2 §5.1e. Tests:
`acceptance_standard_cost`, and S1 to S4 in `property_standard_cost`.

**Receipt values and stock units (acct-zrju.18, acct-zrju.13) SHIPPED**: a receipt sends its total value, and the
ledger posts exactly that value. FIFO, LIFO and specific issues take a share of the layer value, so an empty pool has
no value and the close finds no residue. Each item has one stock unit, which cannot change after the first entry.
Migration `0041`. See design-v3.2 §3.4. Tests: `acceptance_receipt_value`, and random total values in every property
test.

**Period reopen (acct-1vur.9) SHIPPED**: `ledger_reopen_period(period_id, actor, reason)` opens the latest closed
period again, keeps a record, and restarts the pools that halted against that period. It is the exit from
`recalc_escalations`. Migration `0042`. See design-v3.2 §7.5. Tests: `acceptance_reopen_period`, and C11 in
`property_close_period`.

**New periods (acct-1vur.7) SHIPPED**: the database refuses a new period that starts at or before the last closed
day, because that period makes every later close fail. The dates of a period cannot change, also in an update that
changes its state. Migration `0043`. See design-v3.2 §7.2. Tests: `acceptance_period_admission`,
`acceptance_append_only`, and C12 in `property_close_period`.

**Goods that leave before their receipt (acct-zrju.3) SHIPPED**: WAC and STD accept an entry without enough stock, as
FIFO and LIFO do. A WAC shortage gets a temporary cost by the basis of the pool, and the engine replaces it. In the
queue, an entry for a specific unit waits for the receipt of that unit. So no order of the queue workers loses an entry.
The view `negative_pools` shows negative stock. Migrations `0044` and `0045`. See design-v3.2 §3.1 and §3.3. Tests:
`acceptance_staging_drain`, `acceptance_recalc_engine`, and random shortages in every property test.

**Pending close (acct-1vur.18) SHIPPED**: a close takes two or more calls. The first call makes the period pending close, so
it takes no new entry, and waits for the entries that are being saved. The next call posts the queued entries of the
period. Then the period closes. If a person must correct something, the period opens again. An entry that cannot post is
retried or dismissed with a name and a reason. Migrations `0046` and `0047`. See design-v3.2 §7.1. Tests:
`acceptance_close_queue`, and C13 in `property_close_period`.

**An entry that arrives twice (acct-zrju.4) SHIPPED**: a sender that gets no answer sends its entry again. The ledger
returns the first `trx` and writes nothing, and in the queue the second copy is `done`. A copy with other content fails
with `EntryConflict:`. So a repeat does not stop a close. See design-v3.2 §3.1. Tests: `acceptance_repeated_entry`, I11
in `property_ledger_submit_trx`, and E5 in `property_ledger_staging_drain`.

**Journal entries of FIFO and LIFO (acct-zrju.7) SHIPPED**: a receipt posts its value, and an issue posts at the temporary
cost of the pool. The engine posts only the difference to the final cost. So the inventory account of a pool is equal to
its `value_sum` at every moment. The cost of the extra journal row is not measured (`acct-63qs.6`). See design-v3.2
§5.4. Tests: I2, I8 and I10 in `property_ledger_submit_trx`, R3 in `property_recalc_engine`, C2 in
`property_close_period`, and X6 in `property_transfer`.

**Bad input (acct-zrju.5) SHIPPED**: an entry without lines, or of a type that belongs to the ledger, fails and writes
nothing. The method of a pool cannot change after its first entry. Migration `0048`. See design-v3.2 §3.5. Tests:
`acceptance_receipt_value`, and E6 in `property_ledger_staging_drain`.

**Old snapshots (acct-4q3u) SHIPPED**: a transaction above READ COMMITTED does not see what other sessions committed after
its start. So it got around rules that search for entries: the stock unit, the deletion of an item, the average cost
range, the deletion of a period, and the new try of a queue entry. The database now refuses these changes there
(`IsolationLevel:`). Migration `0049`. See design-v3.2 §7.2. Test: `acceptance_period_admission`.

**Wait after a late entry (acct-m0ab.1) SHIPPED**: a late entry has a date before entries that already have a final cost.
The pool now waits one hour after its first late entry, and one pass handles everything that came until then. So many late
entries write one correction for each issue. `recalc_config.late_entry_wait` sets the time, and 0 means no wait. A close and
`ledger_settle_pool()` never wait. The view `recalc_waiting` shows the pools that wait, and `recalc_corrections` shows the
corrections of the last 24 hours. A pass also writes only the layer rows that changed. Migrations `0050` and `0051`. See
design-v3.2 §5.3a. Tests: `acceptance_late_entry_wait`, R13 in `property_recalc_engine`, and `property_transfer`.

**Saved stock at the closed periods (acct-m0ab.3) SHIPPED**: a late entry made the engine read a pool from its first entry
ever. Now the first such pass after a close saves the stock at the end of the closed periods, and each later pass starts
there. A reopen deletes the saved stock. A reseed still reads everything. The costs do not change. Migration `0052`. See
design-v3.2 §5.1f. Tests: `acceptance_closed_state`, and C14 in `property_close_period`.

**Cleanup (acct-zrju.12) SHIPPED**: the crate `ledger-spi-common` is part of `ledger-direct`. `ledger-core` has no average
cost planning any more, because one SQL statement posts each WAC line. One function (`accounts::read`) reads the account
setup for every caller. A failed or empty read is now an error and never the number 0.

## Stack

Rust + `sqlx` (raw SQL, compile-time-checked) + `sqlx-cli` migrations under `db/migrations/`, same as the
rest of the project. Database `poc_v3_2` on the dev container (`localhost:5111`). No task runners; scripts
under `scripts/` are the entry points (per project convention).
