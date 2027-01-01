# Order in the staging queue: research and options

Status: 1A and 2A are built (`acct-zrju.3`). See `design-v3.2.md` sections 3.1 and 3.3. The owner decided 1A earlier, in
Q3b and in the rules for negative stock. Option 2A is an assumption, because the owner did not answer that
question. For decision 3, the owner chose a better order than 3A (`acct-1vur.18`): first the period becomes pending close
and takes no new entry, then the close posts the queue, and then it closes. An entry that cannot post still stops the
close, as in 3A. See `design-v3.2.md` section 7.1. The problem below describes the code before these changes.
Tasks: `acct-zrju.3`, and `acct-1vur.18` for the closed period.

## The problem

An outgoing entry takes goods out of stock. Examples are a shipment to a customer and material for a work order. A receipt
brings goods in.

Documents can put entries in the queue table `ledger_inbox`. Workers take entries from it and post them. Two tests
on the current build, with two workers, show two ways to lose an accepted entry.

### An outgoing entry before its receipt

Worker A takes a receipt. Before A commits it, worker B takes the outgoing entry of the same item. The result depends on the
cost method and on the progress of A:

| Method | A posted the receipt but did not commit | A still has the receipt in its batch |
|---|---|---|
| FIFO, LIFO | Posted | Posted |
| WAC | Outgoing entry fails for good | Outgoing entry fails for good |
| STD | Posted | Outgoing entry fails for good |
| Specific (one cost for each unit) | Posted | Outgoing entry fails for good |

LIFO uses the same statement as FIFO. The test ran FIFO.

"For good" means that the entry gets the state `failed`, and nothing tries it again. The stock is then wrong: the
receipt is in the ledger and the outgoing entry is not.

Strict order does not solve the full problem. A person can also record a receipt after the goods left. With one
worker and perfect order, that outgoing entry still fails.

### A period that closes over a waiting entry

A receipt dated in July waits in the queue. The July close passes, because the close never reads the queue. The worker
then tries the receipt, and it fails for good with `PeriodClosed:`. So July closes without goods that the ledger
already accepted.

## What is already decided

- Convergence decision Q3b (2026-08-07): "The ledger flags negative inventory; it never rejects on quantity." The WAC,
  STD and specific methods did not follow it.
- Owner decision of 2027-01-01 (`acct-1vur.14`): a receipt fills open shortages first, and a period cannot close with
  negative stock.
- WAC costs are estimates until the recalculation engine makes them final (`acct-1vur.16`). The engine already has the
  shortage rule for WAC.

## What other systems do

### ERP systems

| System | Outgoing entry before its receipt | Failed background entry | Close with waiting entries |
|---|---|---|---|
| SAP | Permitted if the material and the storage location are set for it | Stays. A person or a periodic job sends it again | No primary source found |
| Oracle EBS | Permitted by a parameter of the organization | Stays. A person sends it again | Interface table: warning only. Accepted but unposted entries: the close stops |
| Dynamics 365 | Two flags, for quantity and for cost | Warehouse app events: a person resets or deletes them | No primary source found |
| Business Central | Permitted, unless a setting forbids it. Some entry types always refuse | A person restarts it | Refuses open negative entries |
| NetSuite | Permitted. WAC uses the last average. STD uses the standard cost | Not researched | A review task |
| Odoo 18 | Permitted | Not researched | Not researched |
| ERPNext | Refused, unless a setting permits it | Time-outs retry. Other errors need a person | Refuses while a cost repair waits |

- The Oracle manual says of a waiting interface entry: "after you close the period, these transactions cannot be
  processed because they have a transaction date for a closed period." That is our second problem. Oracle only warns.
- For serial numbers the systems disagree. Business Central and ERPNext refuse the outgoing entry. Odoo accepts it, and so does
  Dynamics 365 if negative stock is permitted.

### Queue systems

pgmq, pg-boss, graphile-worker, Oban Pro, River Pro, SQS, Kafka and Azure Service Bus order messages by a key. Each
message has one key. We found no system with several independent keys for one message. One of our documents can touch
many items, so it needs several keys.

- pg-boss states the cost: with 200,000 keys of one job each, one fetch takes "roughly 1s", against 0.1 s without order.
- If a message fails, most of these systems stop its key. So one bad entry stops all later entries of an item.
- The insert order is also not safe. The pg-boss manual says that two transactions with the same key at the same time
  "have no fixed order, because the first to commit can run its job before the other commits."

Oban and River have a different tool for a message that is too early. They put it back and try it again later.

## Decision 1: WAC and STD outgoing entries without enough stock

### 1A. Accept the outgoing entry (recommended)

WAC and STD accept an outgoing entry without enough stock, as FIFO and LIFO do. This completes Q3b.

- A WAC outgoing entry takes the stock that is there at its real share. The rest gets a temporary cost, which is the last average. The
  engine replaces it when the receipt arrives.
- An STD outgoing entry always costs the standard cost, so nothing needs a correction.
- The order of the entries no longer matters. The same rule applies to direct posting.
- The period close still refuses negative stock.
- A view lists the pools with negative stock. Without it, nobody sees the shortage before the close.

Example: a WAC pool has 2 units worth 20. An outgoing entry takes 5. It costs 20 for 2 units, plus 3 × 10 as a temporary cost,
so 50. A receipt of 10 units for 120 arrives. It fills the 3 units for 36. The outgoing entry now costs 56, and the engine posts
the difference of 6. The stock is 7 units worth 84. The total is 56 + 84 = 140, which is 20 + 120.

Result for users: the ledger never stops an outgoing entry because of missing stock. The document that creates the outgoing entry does
that check.

### 1B. Keep the refusal, and try the outgoing entry again later

The outgoing entry waits in the queue until stock arrives. The ledger never holds negative WAC or STD stock. This contradicts
Q3b, and the books miss goods that already left. Direct posting still refuses.

### 1C. Keep the refusal, and order the queue by item

Workers never take two entries of one item at the same time. This needs several keys for one entry, and it does not
help if the receipt arrives late.

## Decision 2: specific units

A specific unit has no cost before its own receipt. No average or standard cost replaces it.

### 2A. Wait for the receipt (recommended)

The outgoing entry stays in the queue with a reason, and a worker tries it again until the receipt is posted. Other entries
continue. Direct posting still refuses, because the caller sees the error at once.

### 2B. Accept the outgoing entry at a temporary cost

Odoo does this. The engine does not cost specific units today, so this needs a new part in the engine.

### 2C. Keep the final failure

A person must enter the outgoing entry again.

## Decision 3: the period close and the queue

### 3A. Refuse the close (recommended)

- The close refuses while the queue holds an entry for the period or an earlier date that is not posted. The report lists the
  entries. `force` does not bypass it.
- This includes failed entries. A person tries each one again, or dismisses it with a name and a reason. Two small
  functions do this, and they complete `acct-gtp7.5`.
- The queue refuses an entry with a closed date immediately, so the sender sees the error.

### 3B. Refuse for waiting entries, and list the failed ones

As 3A, but a failed entry does not stop the close. The report lists it. The risk is that nobody reads the report and
the period closes with a missing document.

### 3C. Warn only

Oracle EBS does this for its interface table. The entry is then lost for the closed period.

## Recommendation

1A, 2A and 3A. Together they mean that an accepted entry is posted, or it stops the close until a person decides.

## Limits of this research

- The serial number rules of Business Central, Odoo and ERPNext come from their source code. We did not run them.
- We read the quotes of Oracle, NetSuite, ERPNext and pg-boss at the source. The other rows rest on one reading of the vendor
  documents.
- The tests cover two workers. They do not measure speed.

## Sources

- SAP negative stocks: https://help.sap.com/docs/SAP_ERP/96bf9ad642cf4b26a29595e3d573fb8c/3657b953cccbb34ce10000000a174cb4.html
- SAP failed documents: https://help.sap.com/docs/ABAP_PLATFORM_NEW/8f3819b0c24149b5959ab31070b64058/4ab0b2f4a19b6d83e10000000a42189c.html
- Oracle EBS period close: https://docs.oracle.com/cd/E26401_01/doc.122/e48829/T372621T378953.htm
- Oracle EBS negative balances: https://docs.oracle.com/cd/E18727-01/doc.121/e13450/T291651T291796.htm
- Dynamics 365 negative inventory: https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/inventory-costing-faq
- Dynamics 365 warehouse app events: https://learn.microsoft.com/en-us/dynamics365/supply-chain/warehousing/warehouse-app-events
- Dynamics 365 serial numbers: https://learn.microsoft.com/en-us/dynamics365/commerce/pos-serialized-items
- Business Central inventory periods: https://learn.microsoft.com/en-us/dynamics365/business-central/finance-how-to-work-with-inventory-periods
- Business Central source: https://github.com/microsoft/BCApps/blob/main/src/Layers/W1/BaseApp/Inventory/Ledger/ItemLedgerEntry.Table.al
- NetSuite cost of negative stock: https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_1497451045.html
- Odoo 18 source: https://github.com/odoo/odoo/blob/18.0/addons/stock_account/models/product.py and https://github.com/odoo/odoo/blob/18.0/addons/stock/models/stock_quant.py
- ERPNext source: https://github.com/frappe/erpnext/blob/version-15/erpnext/stock/stock_ledger.py and https://github.com/frappe/erpnext/blob/version-15/erpnext/stock/utils.py
- pg-boss queues: https://github.com/timgit/pg-boss/blob/master/docs/api/queues.md
- pgmq groups: https://github.com/pgmq/pgmq/blob/main/docs/fifo-queues.md
- graphile-worker claim: https://github.com/graphile/worker/blob/main/src/sql/getJobs.ts
- Oban Pro chains: https://oban.pro/docs/pro/Oban.Pro.Chain.html
- River: https://riverqueue.com/docs/pro/sequences and https://riverqueue.com/docs/snoozing-jobs
- SQS groups: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html
- Kafka: https://kafka.apache.org/43/design/design/
- Service Bus sessions: https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions
