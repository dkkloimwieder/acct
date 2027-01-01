# Options for average cost and for a standard cost change

Status: research and options. The owner did not decide yet. No code changed.
Issues: `acct-zrju.10` (average cost rounding), `acct-1vur.16` (average cost, backdated entries) and
`acct-zrju.11` (standard cost).

The owner fixed two requirements:

1. An average cost pool must never leave value behind.
2. A standard cost change must revalue the stock on hand.

The present code breaks both requirements.

## Part 1: average cost

### What is wrong

An issue posts `quantity x rounded average`. The rounding error of the average is at most half a unit
of value. The issue multiplies that error by its quantity. The code is in `WAC_DEPLETE`
(`ledger-direct/src/cte.rs`) and `aggregate_deplete` (`ledger-core/src/wac.rs`).

Two cases on the live database show the result. The test transaction rolled back.

| Case | Movements | Result |
|---|---|---|
| 1 | Receive 2 at 3 and 1 at 4. Issue 3. | The pool is empty. The inventory account still holds 1. |
| 2 | Receive 4 at 1 and 6 at 2. Issue 9. | One unit stays with a value of -2. The issue of that unit fails. |

One unit of value is one millionth of the currency (design-v3.1 section 3.0). The error is therefore
small for small counts, but it grows with the quantity. A simulation used stock in milligrams, at
1.20 to 1.80 per kilogram, with 4,000 movements:

| Rule | Largest error of one issue | Left when the pool emptied (sum of 209 times) |
|---|---|---|
| Present rule | 4.59 | 141.74 |
| Present rule with a limit at the value left | 3.21 | 0 |
| Option A below | 0.0000005 | 0 |

The middle row is the proposal that I made before this research. It hides the error and does not
correct it, because the issues before the last one still post a wrong cost.

### Option A: take a share of the value (recommended)

The issue posts `round(pool value x issue quantity / pool quantity)`. The pool value is exact and the
average is only for display.

- An issue of the full quantity posts the full value, because the fraction is then 1.
- An issue never posts more than the pool value.
- The journal amount is always equal to the change of the pool value.
- The rounding error of one issue is at most half a unit, for any quantity, compared with the pool value at that
  time. Earlier roundings stay in the pool value. In a later test the total error reached 1.4 units.

I tested these properties on all 36,300 combinations of quantity 1 to 24 and value 0 to 120. The test
ran in Python and again in Postgres with the `banker_div` function of this project. It found no
exception. Case 1 then posts 10. Case 2 posts 14 and leaves 2 for the last unit.

The rule has one limit. If one piece is worth less than half a unit of value, an issue of one piece can
post 0. Example: 100 pieces are worth 30 units, and the issues take one piece each. The first 50 issues
post 5 units and not 15. The pool posts the other 25 units later, so no value stays behind. The error is
at most half a millionth of the currency for each issue.

Effects: no new column and no migration. `trx_line.unit_cost` stays as a rounded value for display, and
`posting_line.amount` is the true cost. Two places must stop multiplying the unit cost by the quantity:
the property test `I2` and the check `V2` in `ledger-bench verify`.

### Option B: option A, and carry the fraction

The pool also stores the fraction that the rounding removed, and the next issue adds it. The example
above then posts 15 units after 50 issues. This removes the limit of option A. It needs a new column and
more logic in the most used statement. The gain is less than one millionth of the currency for each issue.

### Option C: a more precise unit cost

The pool stores the average with more decimals. The error becomes smaller but it does not become zero,
so requirement 1 stays broken. iDempiere uses this method (see the evidence below).

### Option D: post the remainder to a variance account

The issue that empties the pool posts the remainder to variance. The inventory account is then correct,
but the value leaves as variance and not as cost of the goods. The issues before it stay wrong.

### Backdated entries: a gap in options A to D

Options A to D correct the rounding only. They do not correct an issue whose average changes later,
because an entry with an earlier date arrives. The owner named this gap after the first version of this
document.

The present code keeps one average for each pool, and it updates that average in the order of arrival.
It does not read the business date. The recalculation engine skips average cost pools, and the period
close does not recalculate them. A test on the live database shows the result. The test rolled back.

| Order of entry | Cost of the issue of 5 on day 20 | Value of the 15 units left |
|---|---|---|
| Receive 10 at 200 (day 5), receive 10 at 100 (day 10), issue 5 | 750 | 2,250 |
| The same facts, but the receipt of day 5 arrives last | 500 | 2,500 |

The engine returned `"skipped": "non_strict_method"` for the pool, and the issue kept the cost of 500.
Nothing corrects the 250 later. This error is much larger than the rounding error.

Recommendation: an issue posts an estimate at once, from the current average. The recalculation engine
then replays the pool in business-date order and posts the difference. The engine runs in the
background, as it does for FIFO and LIFO. The period close always completes the recalculation first.
Option A stays the rule for each amount, in the estimate and in the replay.

One choice remains inside this design, because the exact average has two common definitions:

- Moving average: each issue uses the average at its own date. This keeps the present meaning of the method.
- Period average: all issues of a period use one average. This needs a period end before a cost is exact.

This design changes a ratified decision. Convergence Q3a states that average cost is final when the
issue posts. The owner must approve that change.

Documentation that supports this pattern:

- Dynamics 365 Supply Chain posts issues at an estimated running average until a
  [recalculation or close](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/inventory-close).
  Its [FAQ](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/inventory-costing-faq)
  names daily, weekly or monthly runs, and warns that frequent runs can affect performance.
- Business Central uses a [period average](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-average-cost)
  for a day, week, month or accounting period, and a batch job corrects the issues.
- Counterexample: the separate [moving average](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/moving-average)
  method of Dynamics 365 does not recalculate for a backdated entry. The present code is similar to this method.

## Part 2: standard cost change

`standard-cost-revaluation-2027-01-01.md` replaces the limits at the end of this part. It also adds
accounting rules, more systems and a wider test.

### What is wrong

`standard_cost` holds one cost for each SKU and location. An update changes the cost and posts nothing.
Live test: receive 10 at 100, change the standard to 120, issue 10. The pool is empty and the inventory
account holds -200.

### The posting, equal in all options

The change posts `quantity on hand x new standard - pool value` between the inventory account and the
revaluation account. The example posts 10 x 120 - 1,000 = 200. The issue then posts 1,200 and the
account ends at 0. The schema already has the revaluation accounts and types, but no code uses them.

One function makes the change. It locks the pool, records the new cost, and posts the revaluation in one
transaction. The issue path already locks the pool before it reads the standard, so no issue can use the
old cost after the change. The database refuses a direct update of the table.

### The question: entries that arrive late

A movement can have a business date before the change and arrive after it. This is normal at the turn of
the year, when a new standard starts on January 1 and December documents still arrive.

I simulated 300 random histories of 60 days. Each test compared the inventory account with quantity x
standard, at the end and on each past day.

| Rule | Wrong at the end | Wrong past days | Refused movements |
|---|---|---|---|
| Present code | 300 of 300 | 15,416 of 18,000 | 0 |
| Option 1: late entry uses the new standard | 0 | 5,113 of 18,000 | 0 |
| Option 2: refuse the late entry | 0 | 0 | 2,384 |
| Option 3: late entry uses the standard of its own date | 0 | 0 | 0 |

### Option 1: current standard only

This is the smallest change. The final balance is correct. The value of a past date is wrong, and a
December receipt reports a part of the revaluation as purchase variance.

### Option 2: refuse entries dated before the change

This is also small, and all dates are correct. The users must enter all old documents before the change.
It conflicts with the design, because the costing plane admits late entries in an open period.

### Option 3: keep a dated history (recommended)

The table keeps each standard with its start time, and rows never change. A movement uses the standard of
its own date. If the standard changed after that date, the same transaction also posts
`quantity x (new - old)` on the date of each change. Example: 5 pieces arrive late with a December date,
and the standard changed from 100 to 120. The receipt posts 500 in December, and the revaluation posts
100 on January 1.

Effects: one migration for the history and its guards, one new function, and a changed lookup in
`hydration.rs` and `standard.rs`. Periods close in date order, so a period after an open period is also
open. The correction can therefore always post.

### Limits that I recommend for options 1 and 3

- A change starts at the time of the call. It cannot start in the past or in the future. A past start
  rewrites issues that already posted. A future start needs a job that posts on time.
- The change covers one SKU at one location, as the table does today.
- Goods in transit and work in process are not pools in the costing plane. The document layer owns them,
  and its port must revalue them.

## Two related defects

Both defects break the same principle. Neither is part of the two decisions above.

1. FIFO and LIFO also post a rounded unit cost times the quantity (`recalc.rs`, the generation delta).
   The period close moves the difference to variance. Example from the code, not run: issue 3 pieces from
   layers 1 at 1 and 2 at 2. The layers hold 5, and the issue posts 6. The cure is to settle on the exact
   layer value.
2. A receipt accepts only a unit cost, not a total value. A transfer that ships 3 pieces worth 10 can
   arrive only as 9 or 12, so the difference stays in the transfer account. Option A does not cure this.
   The cure is an optional total value on a receipt line.

The `specific` method does not have this defect, because each unit has its own exact cost.

## Evidence, and how far to trust it

The recommendations rest on the tests above. Other systems show what is usual. They do not prove that a
rule is correct, and they do not agree with each other.

### Source code that I read

I downloaded files from public GitHub repositories and read them. I did not install or run these systems.
No code was copied.

| System | File and version | What the code does |
|---|---|---|
| Odoo 17 | `stock_account/models/product.py`, branch `17.0` at `b379c96` | An issue takes quantity x price, plus a correction. Together they are equal to option A. If the correction is larger than a limit, the code skips it and value stays behind. |
| Odoo 19 | the same file, branch `19.0` at `96a5827` | The average replay has no such correction. An issue takes quantity x average, with floating point numbers. |
| ERPNext | `stock/stock_ledger.py`, branch `develop` at `c83cb8f` | The code rounds the value that stays, and posts the difference. At quantity 0 it sets the value to 0, so the last issue takes all. It uses floating point numbers. |
| ERPNext | `item_standard_cost.py`, the same commit | A change revalues the stock. It refuses a future date and a date before the last movement. Its message says that it blocks later entries dated before the change. This is option 2. |
| iDempiere | `MCost.java`, branch `master` at `05be584` | This is option C. An issue leaves the average unchanged. |

I ran the Odoo 17 formula alone on 237,180 cases with a price that was rounded correctly. The last issue
always took all the value. With a price that was wrong by 5 cents, it posted 1,050 from a pool of 1,000.

The commits are the branch heads at the time of the download.

### Documentation

- Business Central carries the average cost remainder into the next issue. Its example values three issues
  from 10.00 as 3.33, 3.34 and 3.33. Option A gives the same three numbers.
  [Rounding](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-rounding)
- SAP R/3 4.6C uses the standard of the previous period for a receipt posted to that period, then posts a
  revaluation: 200 pieces x 2 = 400. This is option 3. The page is old, and no current page confirms it.
  [Previous period](https://help.sap.com/saphelp_46C/helpdata/EN/47/61030e49f011d1894c0000e829fbbd/content.htm)
- SAP S/4HANA training text says that a price change revalues the inventory.
  [Changing prices](https://learning.sap.com/courses/product-cost-planning-in-sap-s-4hana/changing-prices-in-the-material-master)
- Oracle Fusion posts (new - current standard) x quantity on hand at the start date.
  [Standard cost method](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25c/fapma/standard-cost-method.html)
- NetSuite posts the value difference to an adjustment account, and it advises against a start in the past.
  [Bulk revaluation](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/bridgehead_N2205569.html),
  [Backdate](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/bridgehead_4337969765.html)
- Dynamics 365 Supply Chain says that a new standard price "will typically revaluate" the stock on hand.
  [Standard cost updates](https://learn.microsoft.com/en-us/dynamics365/supply-chain/cost-management/manage-standard-cost-updates)
- IAS 2 paragraph 21 allows standard cost if the result approximates cost. It does not say how to post a
  change. [IAS 2](https://www.ifrs.org/content/dam/ifrs/publications/html-standards/english/2026/issued/ias2.html)

### What I did not find

- No Oracle page that I read states the rounding rule for a moving average issue. SAP does publish a formula, and
  it is equal to option A. See `average-cost-types-and-rounding-2027-01-01.md`.
- I did not read the US GAAP standard (ASC 330). The other document cites a handbook about it.
- I did not read how other systems treat the remainder of a transfer, except for short parts of ERPNext.
