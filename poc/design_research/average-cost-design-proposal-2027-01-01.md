# Two average cost methods: design proposal

Status: proposal. The owner asked for both methods on 2027-01-01. The points under "Decisions" are open.
No code changed. Background: `average-cost-types-and-rounding-2027-01-01.md`.

## The two methods

Both methods post an issue at once, at an estimate from the current average. The recalculation engine then
replaces the estimate. The engine runs in the background, and the close always completes it first.

| | Moving average | Average by period |
|---|---|---|
| Cost of an issue | The average at the date and time of the issue | One average for all issues of the range |
| Formula | `pool value x quantity / pool quantity` | `(opening value + receipts of the range) x quantity / (opening quantity + receipts of the range)` |
| Configuration | None | Day, week, or the full accounting period |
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

1. Date of a correction (`acct-1vur.17`). The engine dates each correction on the day that it runs. In a live test, a
   correction to an issue of 20 November had the journal date 1 January. A close of December that runs in
   January then puts December cost into January. This affects FIFO and LIFO now, and average cost next.
2. Transfers (`acct-zrju.15`). If the engine corrects a transfer issue, the receiving pool keeps the old cost. Two
   pools that transfer to each other in one range form a circle. In a test with two pools, repeated
   calculation reached the exact result to six decimals in 21 passes.
3. Number of corrections. With a monthly range, one late receipt changes every issue of the month. In a
   test of 4,000 random months it changed 100% of them, 83% with a week and 76% with a day. Many late entries
   must therefore share one run. Related: `acct-m0ab.1`.
4. Range and accounting period. A week can cross a month end. The range must stop at the accounting period
   end, or a closed month changes later.

## Decisions

1. Corrections take the date of the issue in the journal. The row also keeps the time of the run. Recommended: yes.
2. Ranges: day, week, accounting period. Recommended: these three, and no free number of days.
3. A change of method or range starts only at the first day of an open accounting period. Business Central also
   allows only one average period in a fiscal year. IAS 2 paragraph 25 asks for the same formula for
   inventories of a similar nature and use, so the configuration belongs to the item and not to each pool.
4. A manual adjustment of average cost works differently in the two methods.
   - Period average: the adjustment adds a value to one range. It changes the average of that range, so it
     revalues every issue of the range and the closing stock. Later ranges change through their opening value.
     Receipts keep their own cost. Stock on hand at the time of entry does not matter. The range must have an
     opening quantity or a receipt.
   - Moving average: the adjustment revalues the stock on hand at its own date. Only later issues change. It
     needs stock on hand at that date. This form is optional, because a wrong receipt cost is better
     corrected on the receipt itself. Open: include it or not.
5. Transfers inside one range. Recommended first step: calculate pools in the order of the transfers, and stop
   with a clear error for a circle. Add repeated calculation only if real data needs it.

## Order of work

1. `acct-zrju.10`: the share-of-value rule.
2. `acct-1vur.17`: the date of corrections.
3. `acct-1vur.16`: recalculation of the moving average.
4. `acct-zrju.16`: the average by period.
5. `acct-zrju.15`: transfers, before the document layer uses them.

## Test results

- Period average with the share rule: 12,000 simulated pools became empty, and none kept value.
- The largest difference from the exact month average was 2.5 value units for one issue. One value unit is one
  millionth of the currency.
- The data is invented. The tests check the rules, not a real business.
