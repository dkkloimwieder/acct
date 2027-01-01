# Average cost types, and rounding in other systems

Status: research. No code changed. Issues: `acct-1vur.16` (backdated entries) and `acct-zrju.10` (rounding).
The options that wait for a decision are in `cost-valuation-options-2027-01-01.md`.

## Result

1. "Average cost" is the name of at least four different methods. They give different costs from equal facts.
2. Our code uses the first type: a moving average in the order of arrival, which nothing corrects later.
3. Recommended type: a moving average that the engine recalculates in date order.
4. Recommended rounding: an issue takes `pool value x issue quantity / pool quantity`. SAP publishes this
   formula. Each system that stores a rounded average can leave value behind.

## Part 1: types of average cost

Three choices define a type: when the average is calculated, what a late entry changes, and which
stock shares one average.

| Type | When the average is calculated | Effect of a late, backdated receipt | Systems |
|---|---|---|---|
| 1. Moving average, final | At each receipt, in the order of entry | None on issues that already posted | Dynamics 365 "moving average", Oracle EBS average, Oracle Fusion "perpetual average", Dolibarr, our present code |
| 2. Moving average, recalculated | At each receipt, in date order | The system recalculates all later issues | ERPNext, Tryton (recompute), NetSuite, PeopleSoft "retroactive perpetual" |
| 3. Period average | Once for each period, from opening stock plus all receipts | It changes all issues of the period | Oracle Fusion and EBS "periodic average", Oracle process manufacturing, PeopleSoft, SAP actual costing, Dynamics 365 "weighted average" |
| 4. Day or week average | Once for each short period | It changes the issues of that day and later | Dynamics 365 "weighted average date", Business Central (day, week, month or accounting period) |

Types 3 and 4 need a provisional cost until the period ends. Dynamics 365 uses a running average. SAP actual
costing uses the standard price. Oracle Fusion does not send the accounting entries until the period closes.

The accounting rules allow both main forms. IAS 2 paragraph 27 permits an average "on a periodic basis, or
as each additional shipment is received". For US GAAP, the KPMG handbook names a moving average and a
weighted average for the period. I read the handbook and not the US standard (ASC 330).

### Oracle and Dynamics each offer several types

| Product | Name of the method | Type | What is special |
|---|---|---|---|
| Oracle EBS, discrete | Average costing (perpetual) | 1 | "Previously processed transactions, however, are not rolled back and reprocessed" |
| Oracle EBS, discrete | Periodic average costing | 3 | An optional second valuation beside the perpetual one |
| Oracle EBS, discrete | Periodic incremental LIFO | 3, for the layers | Each period with a stock increase makes one layer at the period average |
| Oracle EBS, process | Period moving average (PMAC) | 3 | Opening stock is part of the average |
| Oracle EBS, process | Period weighted average (PWAC) | 3 | Only receipts of the period. Opening stock is not part of the average |
| Oracle EBS, process | Perpetual weighted average (PPAC) | 3, longer | All receipts from the start of the cost calendar to the end of the period |
| Oracle Fusion | Perpetual average | 1 | A backdated entry takes the date of the last processed entry, if that date is later |
| Oracle Fusion | Periodic average | 3 | Entries are final only when the period closes |
| PeopleSoft | Perpetual, periodic, retroactive perpetual | 1, 3, 2 | The retroactive form corrects the issues at the end of the period |
| Dynamics 365 Supply Chain | Moving average | 1 | A backdated entry takes the current average |
| Dynamics 365 Supply Chain | Weighted average | 3 | One average for all open issues since the last close |
| Dynamics 365 Supply Chain | Weighted average date | 4 | One average for each day |
| Dynamics 365, China | Monthly average cost | 3 | Calculates each month separately, also if one close covers two months |
| Dynamics 365, Global Inventory Accounting | Average | Not clear | The page says "perpetual" and does not describe late entries |
| Business Central | Average | 4 | Day, week, month, quarter or accounting period. A backdated entry recalculates all affected entries |
| Dynamics GP | Average perpetual | 1 or 2 | Microsoft describes the formula. I did not find a clear rule for late entries |

The names are not reliable. "Moving average" in Oracle process manufacturing is a period average. "Moving
average" in Dynamics 365 is a perpetual average. "Perpetual" in PPAC is a long period average.

PWAC does not meet the requirement that no value stays behind. Example: opening stock is 100 at 10, the period
receives 100 at 12, and 150 leave. PWAC gives a cost of 12, so the issues take 1,800 of 2,200. The 50 pieces left
then hold 400, but their cost at 12 is 600. PMAC gives 11, and the 50 pieces hold 550, which is equal to their cost.

### Which stock shares one average

- One item at one location: our present pool, and NetSuite "Average" with more than one location.
- One item in a group of locations: NetSuite "Group Average".
- One item in a cost organization: Oracle Fusion periodic average.

A transfer between two locations with different averages changes the average at the destination. A transfer
inside one group does not. This research gives no reason to change our pool.

### How much the types differ

I simulated 300 months of 120 movements for one item, with receipt prices from 0.80 to 1.50. The table shows
the sum of the differences in issue cost, compared with the moving average in date order.

| Type | No late receipts | 10% of receipts late | 30% of receipts late |
|---|---|---|---|
| Moving average, final | 0% | 5.9% | 11.0% |
| Moving average, recalculated | 0% | 0% | 0% |
| Day average | 5.4% | 5.4% | 5.4% |
| Week average | 8.5% | 8.5% | 8.5% |
| Month average | 9.3% | 9.3% | 9.3% |

The percentages depend on the prices and the dates that I invented. They show a pattern and not a forecast.
The period averages are not wrong. They answer a different question. Only the first row depends on the order
in which people enter the documents.

### Why I recommend type 2

- It keeps the present meaning of the method: each issue has the average at its own date.
- Equal facts give equal costs, in any order of entry.
- The recalculation engine already replays FIFO and LIFO pools in date order, so the same engine can serve.
- A period average has no exact cost until the period ends. It also needs a rule for the provisional cost.

Type 3 is the better choice if the business must report one cost for each item and period. Oracle names
legal requirements as a reason for it.

## Part 2: rounding

### What each system does

| System | Cost of an issue | Value left at quantity 0 | Source |
|---|---|---|---|
| SAP ERP and S/4HANA | `total value x quantity / total stock` | None, because a full issue takes the full value | KBA 3243060, public preview |
| Business Central | Average, plus the remainder of the issue before it | None in the example: 3.33, 3.34, 3.33 | Documentation |
| ERPNext | Rounds the value that stays, and posts the difference | Set to 0, so the last issue takes all | Code and documentation |
| Odoo 17 | Quantity x rounded price, plus a correction | None, if the correction is inside a limit | Code |
| Odoo 19 | Quantity x average, floating point | No correction found in the replay | Code |
| Oracle Fusion periodic | Period average | Posts a variance to bring the value to 0 | Documentation |
| Oracle EBS periodic | Period average | Posts a variance if the quantity is 0 | Documentation |
| Oracle EBS moving average | Unit cost with many decimals, amounts with 2 | A support note title and its summary report a value at quantity 0 | Search summary only |
| iDempiere, metasfresh | Quantity x average stored with a fixed precision | Possible | Code |
| Tryton | Quantity x rounded price, exact fraction inside the recompute | Possible | Code |
| Dolibarr | Average stored with a fixed precision | Possible | Code |
| Dynamics AX 2012 (Russia) | Settlement at close | Writes a small difference to a profit or loss account | Archived documentation |

"Possible" means that the code contains no step that removes the remainder. I did not run these systems.

The SAP article is about materials with a standard price. It states that the system values withdrawals by
"the current stock and value situation". An older SAP page states that a goods issue under moving average
price reduces value and quantity "in relation to the price". The two agree, but the public text does not
state the formula for moving average price materials directly.

The Odoo project shows the cost of a correction with a limit. The description of one fix gives this case:
receive 1,000 at 0.17 and 800 at 0.23, then issue both quantities. I calculated it: the average rounds to 0.20,
the issues post 360 and the receipts are 354. The pool keeps -6.00. The project changed the limit more than once.

### Test of the rules on equal movements

Each test has 6 runs of 1,500 random movements. "Worst" is the largest error of one issue, compared with an
exact calculation. "Left" is the sum of the value that stayed in empty pools. Amounts are in the currency.

| Rule | Milligrams, unit 0.000001: worst | left | Pieces, unit 0.01: worst | left |
|---|---|---|---|---|
| Rounded unit cost x quantity (present code) | 6.56 | 239.60 | 4.21 | 179.24 |
| The same, and the last issue takes the rest | 6.03 | 0 | 4.06 | 0 |
| Average stored with 5 decimals | 21.21 | 6,388.67 | 0.011 | 2.98 |
| Average stored with 12 decimals | 0.000018 | 0.0008 | 0.005 | 2.81 |
| Share of the value (recommended) | 0.0000014 | 0 | 0.013 | 0 |
| The value that stays is the rounded exact value | 0.0000010 | 0 | 0.010 | 0 |

- More decimals in the average make the error smaller, but value still stays behind.
- "The last issue takes the rest" empties the pool, but it leaves the errors in the earlier issues.
- The share rule was wrong by at most 1.4 value units. One value unit is a millionth of the currency here.
- The last rule is slightly better, but the pool must also store an exact fraction. The gain is less than one
  value unit for each issue, except for items that are worth less than one unit each.

### Two other causes of a wrong average

Rounding is not the only cause, and the two causes below are larger.

- Negative stock. Microsoft shows a real price near 1.51 that becomes an estimate of 102.00 after an issue
  from negative stock. Our average cost pools refuse a negative quantity today. If that gate goes
  (convergence Q3b), this problem arrives with it, and the recalculation corrects it.
- Late cost changes. SAP shows invoices that arrive after most of the stock is gone. The stock left takes
  the full difference, and the price goes from 1.00 to 1.50, although each invoice said 1.20. A
  recalculation that changes the cost of the receipt at its own date gives 1.20.

ERPNext documents the same point: a value at quantity 0 is "almost always" a recalculation that did not
finish. Rounding is the rare cause.

## How far to trust this

- I read documentation and source code. I did not run any of these systems.
- Vendor pages contain errors. A NetSuite page gives an average of 12 for 90 pieces at 10 plus 100 at 12. The
  correct average is 11.05.
- NetSuite help states that it recalculates costs after a change to the cost history. It does not state how it rounds.
- I found no usable primary source for the rounding in NetSuite, Acumatica, JD Edwards, Sage X3, or Infor.
  Forum posts report small values at quantity 0 for NetSuite, but they are not proof.
- My tests use invented data. They compare rules and do not describe a real business.

## Sources

Documentation:

- SAP: [KBA 3243060](https://userapps.support.sap.com/sap/support/knowledge/en/3243060),
  [Goods issue, 4.6C](https://help.sap.com/saphelp_46C/helpdata/EN/47/61005e49f011d1894c0000e829fbbd/content.htm),
  [Moving average price problems, 4.70](https://help.sap.com/saphelp_470/helpdata/en/db/606dcb2ed211d38a6b0000e83234f3/content.htm),
  [Actual costing, 4.70](https://help.sap.com/saphelp_470/helpdata/en/a5/320e28d56c11d295c200a0c930328a/content.htm)
- Dynamics 365: [Moving average](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/moving-average),
  [Weighted average](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/weighted-average-physical-value-marking),
  [Weighted average date](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/weighted-average-date),
  [Running average](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/running-average-cost-price),
  [Monthly average, China](https://learn.microsoft.com/en-us/dynamics365/finance/localizations/china/apac-chn-monthly-average-cost-model),
  [Global Inventory Accounting](https://learn.microsoft.com/en-us/dynamics365/supply-chain/global-inventory-accounting/conventions)
- Dynamics GP: [Average cost](https://support.microsoft.com/en-au/topic/functionality-of-average-cost-in-microsoft-dynamics-gp-inventory-f7d63c41-9c01-bba8-08a1-d9318da47e56)
- Business Central: [Average cost](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-average-cost),
  [Costing methods](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-costing-methods),
  [Rounding](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-rounding)
- Dynamics AX 2012: [Rounded amounts at closing](https://learn.microsoft.com/en-us/dynamicsax-2012/appuser-itpro/rus-post-rounded-amounts-during-inventory-closing)
- Oracle Fusion: [Cost methods](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/supported-cost-methods.html),
  [Periodic average](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/periodic-average-cost-method.html),
  [Process](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/26a/fapma/periodic-average-costing-process.html),
  [Variance at quantity 0](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25d/fapma/periodic-average-cost-adjustments.html),
  [Backdated entries, 26A guide](https://docs.oracle.com/cd/G49759_01/trans/G46445-01/using-supply-chain-cost-management.pdf)
- Oracle EBS: [Average costing](https://docs.oracle.com/cd/E26401_01/doc.122/e48829/T372621T374058.htm),
  [Periodic costing](https://docs.oracle.com/cd/E18727_01/doc.121/e13635/T372621T378952.htm),
  [Process manufacturing: PMAC, PWAC, PPAC](https://docs.oracle.com/cd/E26401_01/doc.122/e49061/T388436T388443.htm),
  [Support note 1392775.1, not readable without a login](https://support.oracle.com/knowledge/Oracle%20E-Business%20Suite/1392775_1.html)
- PeopleSoft: [Average cost methods](https://docs.oracle.com/cd/G24469_01/fscm92pbr53/eng/fscm/scem/AdministeringtheAverageCostMethods-c9fc81.html)
- NetSuite: [Costing methods](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_N2191818.html),
  [Group average](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_4345703444.html),
  [Recalculations](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_N2197365.html)
- ERPNext: [Zero quantity with a value](https://docs.frappe.io/erpnext/why-does-stock-balance-show-items-with-zero-quantity-but-a-value),
  [Repost item valuation](https://docs.frappe.io/erpnext/repost-item-valuation)
- Standards: [IAS 2](https://www.ifrs.org/content/dam/ifrs/publications/html-standards/english/2026/issued/ias2.html),
  [KPMG inventory handbook](https://kpmg.com/kpmg-us/content/dam/kpmg/frv/pdf/2026/inventory-handbook.pdf), question 3.3.40

Source code, read only, nothing copied:

- Dolibarr `mouvementstock.class.php`, branch `develop` at `cff7da8`
- metasfresh `CurrentCost.java` and `AveragePOCostingMethodHandler.java`, branch `master` at `62cc5c7`
- Tryton `stock/product.py` and `stock/move.py`, default branch at `f6ffa66`
- ERPNext, Odoo and iDempiere: the versions that the options document lists
- The Odoo fix: [commit ae060c6, in a mirror](https://git.coopdevs.org/coopdevs/odoo/OCB/-/commit/ae060c638ded0ab669a6a8e076b30f1a5a22e28a).
  I read its description in a search result, because the page did not load.
