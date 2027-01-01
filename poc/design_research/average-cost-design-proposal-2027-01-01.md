# Two average cost methods: approved design

Status: approved by the owner on 2027-01-01. All 13 rules are built.
Background: `average-cost-types-and-rounding-2027-01-01.md`.

## The approved rules

1. An item uses one of two methods: moving weighted average or period weighted average.
2. An issue posts at once, at an estimate from the current average.
3. Each issue takes `pool value x issue quantity / pool quantity`. An issue that empties the pool takes all
   the value that is left.
4. Moving weighted average: the final cost of an issue is the average at its own date and time.
5. Period weighted average: all issues of the range get one average,
   `(opening value + receipts) / (opening quantity + receipts)`.
6. The range is any number of days, or the full accounting period. The first range starts at the start of the
   accounting period. The last range stops at its end.
7. A late, backdated entry makes the engine recalculate all the issues that it affects.
8. Recalculation runs in the background. It always finishes before a period closes.
9. A correction is the new cost minus the posted cost. Its journal date is the date of the original issue. The
   time of the run is also kept.
10. A closed period never changes. A period cannot close with negative stock.
11. A manual cost adjustment exists only for the period weighted average. It adds a value to one range, so it
    revalues every issue of the range and the closing stock.
12. The method and the range belong to the item, not to the location. They can change only on the first day of an
    open accounting period.
13. A corrected transfer also corrects the cost at the receiving location. If transfers form a circle inside one
    range, the engine stops with a clear error.

## The two methods

Both methods post an issue at once, at an estimate from the current average. The recalculation engine then
replaces the estimate. The engine runs in the background, and the close always completes it first.

| | Moving weighted average | Period weighted average |
|---|---|---|
| Cost of an issue | The average at the date and time of the issue | One average for all issues of the range |
| Formula | `pool value x quantity / pool quantity` | `(opening value + receipts of the range) x quantity / (opening quantity + receipts of the range)` |
| Configuration | None | A number of days, or the full accounting period |
| A late entry changes | The later issues, until the period end | All issues of its range and of the later ranges |
| The cost is exact | When all earlier entries are in the ledger | When the range ends and its entries are in the ledger |

The opening stock is part of the period average. If it is not (Oracle PWAC), value stays behind.

## What Oracle does

- Process manufacturing has a cost calendar with its own periods, for example a monthly or a quarterly calendar.
- Fusion takes the cost periods from the ledger calendar. A cost book without a ledger can have its own periods.
- Fusion recalculates as often as you run the process. The result is final only after the period closes.
- Fusion accepts a value adjustment, and an override of the opening cost. Both change the average of the period.
- Oracle EBS has a separate iterative processor for transfers between cost groups.

Sources: [process manufacturing setup](https://docs.oracle.com/cd/E26401_01/doc.122/e49061/T388436T388440.htm),
[Fusion 26A guide](https://docs.oracle.com/cd/G49759_01/trans/G46445-01/using-supply-chain-cost-management.pdf),
[Fusion process](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/26a/fapma/periodic-average-costing-process.html),
[Fusion adjustments](https://docs.oracle.com/en/cloud/saas/supply-chain-and-manufacturing/25d/fapma/periodic-average-cost-adjustments.html),
[EBS periodic costing](https://docs.oracle.com/cd/E18727_01/doc.121/e13635/T372621T378952.htm).

## Problems to solve

1. Date of a correction (`acct-1vur.17`). The engine dated each correction on the day that it ran. In a live test, a
   correction to an issue of 20 November had the journal date 1 January. A close of December that runs in
   January then puts December cost into January. Solved for FIFO, LIFO and average cost.
2. Transfers (`acct-zrju.15`). If the engine corrects a transfer issue, the receiving pool must get the new cost.
   Solved. Two pools that transfer to each other in one range form a circle, and the engine stops there. In a
   test with two pools, repeated calculation reached the exact result to six decimals in 21 passes.
3. Number of corrections. With a monthly range, one late receipt changes every issue of the month. In a
   test of 4,000 random months it changed 100% of them, 83% with a week and 76% with a day. Many late entries
   must therefore share one run. Related: `acct-m0ab.1`.
4. Range and accounting period. A range must not cross a period end, or a closed month changes later. So the
   days count from the start of the period, and the last range stops at its end.

## Reasons for the decisions

- Rule 6: the days count from the start of the accounting period, because a range must not cross its end.
- Rule 11: Oracle also permits an adjustment of a moving average, but that one revalues only the stock on hand.
  Under our moving method, the correct tool is a correction of the receipt cost. The range of an adjustment
  must have an opening quantity or a receipt. Receipts keep their own cost, and later ranges change through
  their opening value.
- Rule 12: IAS 2 paragraph 25 asks for the same formula for inventories of a similar nature and use. Business
  Central also allows only one average period in a fiscal year.
- Rule 13: repeated calculation for circles comes only if real data needs it.

## Order of work

1. `acct-zrju.10`: the share-of-value rule. Built.
2. `acct-1vur.17`: the date of corrections. Built.
3. `acct-1vur.16`: recalculation of the moving average. Built. The 13 rules do not say what happens if an issue has
   an earlier date than its receipt. The engine uses the shortage rule of FIFO and LIFO (`acct-1vur.14`): the next
   receipt fills the oldest short issue first, at the receipt cost.
4. `acct-zrju.16`: the average by period. Built. Design-v3.2 §5.1c describes it. The 13 rules do not state these
   points:
   - For dates that no accounting period covers, the days count from the end of the previous period.
   - The first choice for an item is free while the item has no entry.
   - An adjustment that no stock can carry blocks the close until a receipt arrives or the operator reverses it.
5. `acct-zrju.15`: transfers. Built. Design-v3.2 §5.1d describes it. The 13 rules do not state these points:
   - A transfer receipt names its shipment and carries no cost of its own. It cannot take more units than the
     shipment has.
   - A circle can also come from negative stock, if the returned goods fill the shortage of their own shipment.
   - A circle stops all costs of its pools, also for earlier dates, and it blocks the close.

## Test results

- Period average with the share rule: 12,000 simulated pools became empty, and none kept value.
- The largest difference from the exact month average was 2.5 value units for one issue. One value unit is one
  millionth of the currency.
- The data is invented. The tests check the rules, not a real business.
