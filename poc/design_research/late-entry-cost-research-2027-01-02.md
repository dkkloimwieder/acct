# The work that late entries cause: research and options

Date: 2027-01-02. Task: `acct-m0ab.1`. Status: the owner chose option 1 with a configuration value.
The numbers in this document are from before the change. The rule is in design-v3.2 §5.3a.

A late entry is an entry with a date before entries that already have a final cost.

## 1. The problem

Example: an item has 100 shipments a day. Today a person enters a receipt that is dated three weeks ago.
The cost of each shipment after that date can change.
The engine must calculate these shipments again and post the difference for each one that changed.

The engine has two costs for this work, and each one needs its own solution:

- Read: the engine reads the history of the item at that location from the first entry ever.
- Write: the engine adds permanent rows for each shipment with a new cost. If ten late entries cause ten runs, one
  shipment can get ten corrections.

The load test of 2026-07 filled about 70 GB of disk this way (`bench/soak-results.md` §4).

The permanent rows stay because the journal and the cost history are append-only.

## 2. What our code does now

- The feed records the earliest late entry for each pool. A pool is one item at one location.
- The engine takes the pool at once. Late entries that arrive before the run starts share that run. Later ones do not.
- A late entry always starts a calculation from the first entry of the pool (decision D11).
- The engine writes only the shipments with a new value. A run without a change writes no permanent row.
- Each run deletes and writes again all open layers, also if only one layer changed. A layer is the rest of one receipt.
- If 200 entries of a pool wait for their cost, the ledger refuses new entries for it (`53400`, design-v3.2 §5.3).
- No entry can get a date in a closed period. So the close already limits how far back a late entry can go.

## 3. Our own numbers

### 3.1 The size of one correction

One item with 2,000 shipments got one late receipt on the development database, and the transaction was rolled back.
All 2,000 shipments changed. The sizes are small-sample values, so read them as approximate.

| Method | Tables and indexes | Write-ahead log |
|---|---:|---:|
| FIFO | 721 bytes | 1,346 bytes |
| WAC | 528 bytes | 1,118 bytes |

### 3.2 How many corrections occur

A small program used the real cost functions of `ledger-core` for one item at one location, without a database.
Each number is the average of three random histories, for the last 30 days of the history.
At the end of each variant, every cost was equal to a full calculation from the first entry.
The workloads are our assumptions, not data from a real company. Stock is rarely negative, and transfers do not occur.
During a wait, all new entries of the pool wait for their final cost.

Case "morning typing": 100 shipments a day, about 5 receipts a day. A person enters 20 percent of the documents on the
next morning between 8:00 and 9:00.

| Run for late entries | Runs | Corrections FIFO | LIFO | WAC | Entries read |
|---|---:|---:|---:|---:|---:|
| For each one (now) | 638 | 5,664 | 2,355 | 37,720 | 2,983,398 |
| Each 15 minutes | 119 | 3,515 | 1,409 | 10,490 | 562,275 |
| Each hour | 30 | 1,813 | 736 | 2,878 | 141,155 |
| Each day | 30 | 1,820 | 743 | 2,885 | 142,719 |

Case "backlog": 100 shipments a day, about 5 receipts a day. 20 percent of the documents arrive about 5 days late, spread
over the day and the night.

| Run for late entries | Runs | Corrections FIFO | LIFO | WAC | Entries read |
|---|---:|---:|---:|---:|---:|
| For each one (now) | 623 | 36,290 | 18,330 | 174,631 | 2,876,937 |
| Each hour | 416 | 34,141 | 17,164 | 149,213 | 1,923,605 |
| Each day | 30 | 17,265 | 7,173 | 41,547 | 140,381 |

Case "normal": 20 shipments a day, one receipt each 15 days, one year of history, 5 percent about 2 days late.

| Run for late entries | Runs | Corrections FIFO | LIFO | WAC | Entries read |
|---|---:|---:|---:|---:|---:|
| For each one (now) | 31 | 5 | 0 | 100 | 219,071 |
| Each day | 19 | 5 | 0 | 86 | 131,896 |

### 3.3 What the numbers say

- In the normal case the corrections are few. About 90 percent of the runs change nothing, but each one reads everything.
- Many corrections occur if an item has many receipts and many late documents. WAC is the worst case, because one late
  receipt moves the average of almost every later shipment.
- A wait helps if late entries arrive together. One hour cuts the WAC corrections by 13 times in the morning case, but
  only by 1.2 times in the backlog case. One day cuts them by 4 times there.
- The start position changes only the reading. In the normal case, a start at the beginning of the open month reads 9,334
  entries, not 219,071. A start at the late entry reads 1,214.

## 4. What other systems do

"Source" means that we read the code of the vendor or project. "Document" means vendor documentation.
Rows with a star are checked a second time in the downloaded file. The others come from one reading.

| System | Start of the calculation | Combines late entries | Limit for old dates | Evidence |
|---|---|---|---|---|
| ERPNext * | The late entry | Yes, hourly or each 15 minutes | Freeze date, age in days, role | Source |
| Tryton * | The last receipt before the late entry | Yes, one daily run for each product | Closed period | Source |
| Openbravo * | The late entry | No | Closed period | Source |
| Odoo 20 | The last manual cost, or the first entry | No, the user waits | None found | Source |
| iDempiere | The late entry | No | Age in days, closed period | Source |
| Business Central * | The earliest marked period | Yes, old dates wait for a batch run | Closed period, earliest valuation date | Source |
| Dynamics 365 SCM * | The last close | Yes, recalculation or close | Last close | Document |
| NetSuite | The late date | Yes, hourly or in a time window | Not found | Document |
| Oracle EBS, perpetual average * | No calculation of old shipments | Not applicable | Not found | Document |
| Oracle EBS, periodic cost | The first day of the period | Yes, one run for the period | Period | Document |
| SAP, moving average | Apparently no calculation of old shipments | Not applicable | Previous period | Document |
| IFS Cloud | The changed receipt | Not found | Not found | Document |

Findings:

- Most systems that correct old shipments combine late entries, and the usual interval is between 15 minutes and one day.
- Business Central has the choice in its configuration: Never, Day, Week, Month, Quarter, Year or Always. An entry that is
  older than this limit does not start a calculation at once.
- Only ERPNext and Openbravo stop when the new state is equal to the old state.
- Dynamics 365 has a minimum amount, default 1.00. Its documentation says that a lower value gives "more accurate results".
- ERPNext had wrong results from its early stop, because a saved row can look correct while a later one is wrong.
- NetSuite warns against a close during a recalculation. Our close already stops the engine and does all open work itself.

Main sources: the repositories of ERPNext (`stock/stock_ledger.py`, `repost_item_valuation.py`), Tryton
(`modules/stock/product.py`), Openbravo (`AverageCostAdjustment.java`), Odoo (`stock_account`), iDempiere
(`DocManager.java`), and Business Central AL 28.8 (`ItemJnlPostLine`, `InventorySetup`, read through a third-party mirror).
Documents:
[Dynamics 365](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/inventory-costing-faq),
[Business Central](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-cost-adjustment),
[NetSuite](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/bridgehead_N2198841.html),
[Oracle EBS](https://docs.oracle.com/cd/E18727_01/doc.121/e13635/T372621T375126.htm),
[SAP](https://help.sap.com/docs/SAP_ERP/c587d5cadece40a285ce9a6d4a2a4908/415fb6531de6b64ce10000000a174cb4.html),
[IFS](https://docs.ifs.com/ifsclouddocs/25r2/MaintainInventory/AboutCascadeUpdateofInvTrans.htm).

## 5. Options

### Option 1: wait and combine (recommended for `acct-m0ab.1`)

After a late entry, the pool waits for a configured time, default one hour. Then one run handles all entries that arrived.

- The wait starts at the first late entry. A later one does not start it again, so a busy item cannot wait forever.
- The run starts earlier if 100 entries of the pool wait. So the wait never causes the refusal at 200 entries.
- A close, and a request for one pool (`ledger_settle_pool`), never wait.
- A pool without a late entry works as now.
- A location that receives a corrected transfer does not wait a second time.
- During the wait, the inventory value is correct for the posted costs, but shipments of this pool have an estimate.
- The configuration value 0 gives the behavior of today.

Result: fewer runs, fewer corrections, and less reading. The final costs are the same as now.

Two small parts belong to this option:

- Write only the layers that changed, not all open layers.
- Show the number of corrections for each entry in a view, so that an operator sees a problem before the disk is full.

### Option 2: start at the last close (recommended next, `acct-m0ab.3`)

Each close saves the stock state of each pool. A late entry then starts at the last close and not at the first entry ever.
This is exact, because no entry can change a closed period.

Two actions still read everything from the first entry: the repair after a lost feed, and the calculation after a reopen.
So they still find a difference in a closed period. A reopen deletes the saved state of that period.
This changes decision D11. It reduces only reading, so it does not replace option 1.

### Option 3: refuse or limit old dates (not recommended)

Some systems refuse an entry that is older than a number of days. Our rule is that the true date is always accepted in an
open period (design-v3.2 §3a). A refusal makes people enter a false date, and then the cost is wrong without a sign.
The period close already is the limit.

### Option 4: ignore small differences (not recommended)

In the normal case all WAC corrections were below one cent for a shipment. A minimum amount removes them, but then
the costs are no longer exact, and a difference stays in the stock value. The rows are few in that case, so the gain is small.

### Option 5: stop when the state is equal again (not recommended now)

A late receipt changes the quantity in stock at each later moment, so the state is usually never equal again. The engine
already writes nothing for shipments without a change. So an early stop saves only reading, and it is a known source of errors.

### Option 6: delete old corrections (separate task, `acct-m0ab.2`)

Journal rows must stay. The older cost versions of a shipment can go after a close, but a reopen must still work.
This limits storage after the fact. It does not reduce the work.

## 6. Recommendation

Build option 1 now with a default of one hour, and then build option 2 as `acct-m0ab.3`.
Option 1 reduces the writing and option 2 reduces the reading.

The task text asks for a repeat of the load test. The owner does not permit load tests now. So the proof is a set of
deterministic tests: many late entries cause one run, and the final costs are equal to a full calculation.
The repeat of the load test stays open in `acct-63qs.6`.

## 7. Decision

The owner decided on 2027-01-02: build option 1. The length of the wait is a configuration value for the whole system,
and its default is one hour.

The owner also decided to build option 2, with one change. The close saves nothing. The first late entry after a close
still reads everything since the last saved stock, and then saves the stock at the closed date. So the close stays as
fast as before, and a pool without late entries needs no saved stock. See design-v3.2 §5.1f.
