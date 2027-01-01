# Standard cost revaluation: research and options

Status: research and options. The owner did not decide yet. No code changed.
Issue: `acct-zrju.11`.

This paper replaces the limits for a standard cost change in
`cost-valuation-options-2027-01-01.md`, Part 2. That paper recommended that a change can start only at
the time of the call. The new evidence does not support that limit.

## Terms

- Standard cost: a fixed unit cost that people set in advance.
- Revaluation: a posting that moves the stock value to a new standard cost.
- Late entry: a movement that arrives after the change, with a date before the change.
- Purchase variance: the difference between the purchase cost and the standard cost.

## The problem

`standard_cost` holds one cost for each SKU and location. An update of the table posts nothing. Receive
10 at 100, change the standard to 120, and issue 10. The stock is 0 and the inventory account holds -200.

The document layer has the same gap in one case. `post_standard_cost_roll` accepts a future date, but it
posts no revaluation for that change. I read the function and found no later step that posts it.

## What other systems do

"Not stated" means that the pages that I read are silent.

| System | Start of a change | Late entry | What is revalued |
|---|---|---|---|
| SAP | Training text: a cost estimate starts in the current or a future period. Manual price change (MR21): the previous period also works. | It uses the price of the previous period. The system then posts a revaluation. | Stock. Transit and work in process: not stated. |
| Oracle Fusion | Past, current or future date. | Backdated movements in general get the later of their own date and the last processed date. For standard cost: not stated. | Stock and open work orders. Transit: not stated. |
| Oracle E-Business Suite | Not stated. Advice: run it at the start of a period. | Not stated. | Stock, goods in transit, standard work orders. |
| NetSuite | Past date is possible in an open period. The vendor advises against it. | Not stated for standard cost. | Stock. The rest: not stated. |
| Dynamics 365 Supply Chain | The system date. Users prepare a pending cost first. | Not stated. | Stock. The rest: not stated. |
| Business Central | Past date is possible. | The page contradicts itself. | Stock, and work in process under conditions. |
| PeopleSoft | Not stated. | Not stated. | Stock, goods in inspection, work in process. |
| ERPNext (code) | Not in the future. Not before the last movement. | Refused. | Stock in all warehouses of the company. |
| metasfresh (code) | Past date. It recalculates each later movement. | Not examined. | Stock. |
| Odoo 19 (code) | The time of the change. | The stock value is always quantity x price, so no entry is refused. | Stock. |

Three facts stand out:

1. All systems above give the stock the new value when the standard changes. Dynamics 365 says
   "typically". Odoo 19 stores the new price with its date and calculates the value from it.
2. Where a source names the account, it is not the purchase variance account. SAP shows a "Profit from
   revaluation". NetSuite and E-Business Suite use an adjustment account. metasfresh uses revenue.
3. Six of the ten systems accept a start in the past in some form: SAP, Oracle Fusion, NetSuite,
   Business Central, metasfresh and ERPNext. ERPNext accepts it only if no later movement exists.

### Errors that I found in these sources

- metasfresh books a cost decrease wrongly. Its code debits and credits the same inventory account, so
  the decrease never reaches the books (`Doc_CostRevaluation.java`).
- Business Central says that an issue dated before the revaluation is not affected if it arrives later.
  The table on the same page says that it is affected.
- Two Oracle Fusion pages disagree on the late entry rule. One takes the later of two dates. The examples on the
  other page use the cost cutoff date.

These cases show why a rule needs its own test here.

## Accounting rules

- US GAAP accepts standard costs "if adjusted at reasonable intervals to reflect current conditions"
  (ASC 330-10-30-12). They must approximate a recognized cost method at the balance sheet date.
- US GAAP also says: "Only in exceptional cases may inventories properly be stated above cost"
  (ASC 330-10-35-15).
- IAS 2 paragraph 21 permits standard cost "if the results approximate cost". Standards are "regularly
  reviewed and, if necessary, revised".
- KPMG advises companies to add normal variances back to the stock value at each balance sheet date.
  This is the advice of a firm. It is not the text of the standard.

I read the ASC text as quoted in the KPMG handbook, not in the codification itself. No source that I
read names the account for the difference.

The consequence for the ledger is small. The ledger must show the revaluation amount apart from the
purchase variance. The finance team then decides at the period end which part belongs in the stock
value. The ledger cannot know whether a standard approximates the real cost.

## Decision 1: how to value a late entry

| Option | Rule | Effect |
|---|---|---|
| 1A | Use the newest standard. | The end balance is correct. Values of past dates are wrong. |
| 1B | Refuse the entry. | All dates are correct. Users cannot enter late documents. |
| 1C (recommended) | Use the standard of the entry date, then post `quantity x (new - old)` at each later change. | All dates are correct. No entry is refused in an open period. |

Example for 1C: the standard changes from 100 to 120 on January 1. A receipt of 5 arrives on January 4
with a date of December 30. It posts 500 in December, and the revaluation posts 100 on January 1. SAP
publishes the same rule with the example 200 pieces x 2 = 400.

## Decision 2: when a change can start

| Option | Rule | Effect |
|---|---|---|
| 2A | Only at the time of the call. | Least code. A January 1 standard needs a user at midnight. |
| 2B | In the past, if the SKU has no later movement at that location. | Little code. One early movement on January 1 blocks the change. |
| 2C (recommended) | At any time in an open period. Each later movement gets a correction on its own date. | The change can be entered days late, and the books are correct. More code than 2A or 2B. |

Example for 2C: the stock is 10 on January 1 at a standard of 100. On January 2, a receipt of 5 at 110
and an issue of 4 post. On January 3, a user enters a standard of 120 that starts on January 1.

| Date | Posting | Inventory | Other account |
|---|---|---|---|
| January 1 | Revalue 10 pieces by 20 | +200 | Revaluation -200 |
| January 2 | Correct the receipt of 5 | +100 | Purchase variance -100 |
| January 2 | Correct the issue of 4 | -80 | Cost of goods sold +80 |

The stock is 11 pieces. The inventory account holds 1,000 + 500 - 400 + 200 + 100 - 80 = 1,320, which is
11 x 120.

Option 2C is cheap in arithmetic. The correction of each movement is `quantity x (new - old)`. It needs no
replay by the recalc engine, and it has no rounding. It is the same principle as the average cost
correction (`acct-1vur.17`): a correction carries the date of the issue that it corrects.

## Test of the rules

I simulated two locations for 60 days, with 300 random histories for each rule. The histories contain
receipts, issues, partial transfers, late entries up to 20 days old, several changes, and period closes.
A separate replay calculated each account from nothing with the final standards. I compared each account
on each day: inventory, cost of goods sold, purchase variance, revaluation, transit and the source.

| Late entry | Start of a change | Histories with an error | Wrong inventory days | Refused |
|---|---|---|---|---|
| 1A | 2A | 296 of 300 | 9,306 of 36,000 | 0 |
| 1B | 2A | 0 | 0 | 2,388 movements |
| 1C | 2A | 0 | 0 | 0 |
| 1C | 2B | 0 | 0 | 1,788 of 2,134 changes |
| 1C | 2C | 0 | 0 | 161 changes in a closed period |
| 1C | Past start that revalues only the stock of today | 298 of 300 | 13,616 of 36,000 | 161 changes in a closed period |

No run posted into a closed period. The refusal count of 2B is high because the simulated items move often and
the changes start up to 20 days back. The count does not predict real use.

I also planted two faults in rule 2C: no correction of transfer receipts, and no stop at the next
change. The comparison found both. This is a test of the rules in Python. It is not a test of ledger code.

## Rules that I propose

1. Each standard has a start time. The table keeps all standards, and rows never change.
2. A movement uses the standard that applies on its own date. A movement at the exact start time uses
   the new standard.
3. A change posts `stock at the start x (new - old)` to the revaluation accounts, dated at the start.
4. A late entry uses the standard of its own date. It also posts one revaluation for each later change.
5. A change can start at any time in an open period. It cannot start in the future or in a closed period.
6. A change with an earlier start corrects each movement from the start to the next change. An issue
   corrects its own cost account. A receipt corrects the purchase variance.
7. If the change corrects a transfer shipment, it also corrects the receipts of that shipment. The
   receiving location keeps its own standard, so its correction goes to the variance account.
8. The first standard of a SKU and location applies to all earlier dates.
9. A second change with the same start replaces the first and posts the difference. A user can correct a
   wrong standard in this way.
10. One change covers one SKU at one location, as the table does today. A caller can put several changes
    in one transaction.
11. One function makes the change, the postings and the pool update together. The database refuses a
    direct change of the table.

### Consequences

- A future start is not necessary. Users prepare the list in advance and enter it on or after the start date.
  Rule 5 makes the result correct if they are late.
- No preview function is necessary at first. A caller can make the change, read the postings, and roll
  back the transaction.
- A customer return is a receipt with its own cost. It enters stock at the standard, and the difference
  is a variance. If a change corrects the original issue, the earlier return keeps its entered cost.
- A FIFO or LIFO shortage with the basis `standard` uses the standard of the issue date. That cost is
  temporary, and the next receipt replaces it.
- Work in process and goods in transit are not pools in the costing plane. The port of the document
  layer must revalue them. Transfer transit is correct through rule 7.

## Conflict with the design

`design-v3.2.md` section 10 lists "effective-dated standard costs" as out of scope. `design-v3.1.md`
says that a backdated transaction uses the current standard. Option 1C changes both statements. Options
1A and 1B keep the table without dates. If the owner accepts 1C, the same change must update the design.

The present schema also needs two additions: a history of `standard_cost`, and a period guard for the
new postings. The existing correction guard covers only the event type `cost_adjustment`.

## Sources

Vendor pages are claims. I did not operate any of these systems.

- SAP: [late entry](https://help.sap.com/saphelp_globext607_10/helpdata/en/47/61030e49f011d1894c0000e829fbbd/content.htm),
  [change in the previous period](https://userapps.support.sap.com/sap/support/knowledge/en/3766907),
  [mark and release](https://learning.sap.com/courses/product-cost-planning-in-sap-s-4hana/understanding-mark-and-release)
- Oracle Fusion: [formula](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/standard-cost-method.html),
  [past date](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/how-do-i-set-up-a-standard-cost-that-s-effective-from-a-past.html),
  [effective date](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/effective-date.html),
  [open work orders](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/how-do-standard-cost-updates-impact-open-work-orders.html),
  [cutoff dates](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/cost-cutoff-dates.html),
  [backdating examples](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/examples-of-backdating-of-transactions.html)
- Oracle E-Business Suite: [standard cost update](https://docs.oracle.com/cd/E26401_01/doc.122/e48829/T372621T373688.htm)
- PeopleSoft: [revaluation](https://docs.oracle.com/en/applications/peoplesoft/financials-and-supply-chain-management/9.2.056/peoplesoft-cost-management/understanding-standard-cost-revaluation-transactions.html)
- NetSuite: [questions](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_N2211106.html),
  [advice on past dates](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/bridgehead_4337969765.html),
  [adjustment account](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/bridgehead_N2205569.html)
- Dynamics 365: [updates](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/manage-standard-cost-updates),
  [activation date](https://community.dynamics.com/article/KA-23968)
- Business Central: [revaluation](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-revaluation)
- Accounting: [IAS 2](https://www.ifrs.org/content/dam/ifrs/publications/html-standards/english/2026/issued/ias2.html),
  [KPMG inventory handbook](https://kpmg.com/kpmg-us/content/dam/kpmg/frv/pdf/2026/inventory-handbook.pdf),
  Question 3.3.20 and section 3.3.50
- Source code, branch heads on 2027-01-01: ERPNext `develop` `eb62408` (`item_standard_cost.py`,
  `stock_ledger.py`), metasfresh `master` `62cc5c7` (`CostingService.java`, `Doc_CostRevaluation.java`),
  Odoo `19.0` `1a4b0b3` (`stock_account/models/product.py`)

I did not find a page that describes late entries for standard cost in Dynamics 365, NetSuite,
PeopleSoft or Oracle E-Business Suite.
