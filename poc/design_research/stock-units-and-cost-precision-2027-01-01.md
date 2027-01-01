# Stock units and cost precision: research and options

Status: the owner accepted options 1A, 2A and 3A with the 10 rules on 2027-01-01. The costing rules are built:
see `design-v3.2.md` section 3.4. The problem below describes the code before that change.
Issue: `acct-zrju.18`. Related: `acct-zrju.13`.

## The problem

The costing plane stores a quantity as a whole number, but no rule says of what. It stores a unit cost as a whole
number of millionths of the currency. A receipt sends its quantity and its unit cost, and the ledger multiplies them.
So the ledger never sees the amount that the company paid.

This loses money in the books for every costing method, also with ordinary units:

| Purchase | Stock quantity | Stored unit cost | Value in the ledger | Difference |
|---|---|---|---|---|
| 3,000 kg for 1,000.00 | 3,000,000 g | 0.000333 | 999.00 | -1.00 |
| 3,000 kg for 1,000.00 | 3,000 kg | 0.333333 | 999.999 | -0.001 |
| 1,000 lb for 2,000.00 | 453,592 g | 0.004409 | 1,999.887 | -0.113 |
| 1 t for 500.00 | 1,000,000,000 mg | 0.000000 | 0.00 | -500.00 |

FIFO and LIFO add a second error of the same type. They cost an issue with a rounded unit cost (`acct-zrju.13`).

`design-v3.1.md` section 3.0 says that quantities are in millionths too. The code does not do that. It multiplies
the quantity and the unit cost without a division by one million.

## What other systems do

### Stock unit

| System | Unit of the stock | Role of the unit type | Evidence |
|---|---|---|---|
| SAP | The base unit of each material | Conversion is set for each material | Documentation |
| Oracle EBS | The primary unit of each item in an organization | Each class has a base unit for conversions only | Documentation |
| Business Central | The base unit of each item | Other units of the item convert to it | Documentation |
| NetSuite | A stock unit for each item. Work orders store base units | Each units type has one base unit | Documentation |
| ERPNext | The stock unit of each item | Conversion factor for each item, 9 decimals | Code |
| Odoo 19 | The unit of each product | Units form chains, for example kg = 1000 g | Code |
| iDempiere, metasfresh | The unit of each product | Conversion for each unit pair or product | Code |

So the usual answer is one stock unit for each item. A unit type has a base unit only to calculate conversions. Steel
can count in kilograms and a spice in milligrams.

A later change of the stock unit is a known danger:

- ERPNext refuses it after the first stock entry and asks for a new item.
- NetSuite refuses a change of the units type after it is assigned to an item.
- SAP blocks it while orders, routings or other objects use the material.
- Odoo permits it with a warning that 1 old unit becomes 1 new unit.

### Quantity precision

Most of these systems store decimal quantities and round them. Oracle supports 5 decimals. It ignores a transaction
that rounds to zero. In Business Central, 5/6 of a box of 6 becomes 4.99998 pieces, and a later release added a
rounding precision for each item to get 5. Odoo and ERPNext use floating point numbers and round after each step. Our
whole numbers do not have this problem.

### Cost precision

| System | Method | Evidence |
|---|---|---|
| SAP | The price is for a number of units, the price unit. 0.003 for one piece is stored as 3.00 for 1,000 | Documentation |
| Dynamics 365 | Price unit and price quantity, with 2 decimals by default | Documentation |
| ERPNext | Stock value is stored. The rate is value divided by quantity | Code |
| Odoo 19 | Each stock move stores its value | Code |
| iDempiere, metasfresh | Cost with a costing precision of its own | Code |
| Business Central | An entry stores its cost amount. Rounding entries clear the rest | Documentation |

SAP also calculates the moving price from the total value and the total stock. The value leads, and the price is the
result. ERPNext, Odoo and Business Central store the value of each entry too.

## Decision 1: the unit of the stock quantity

- 1A (recommended): one stock unit for each item. It is the smallest step in which the item moves, and the quantity is
  a whole number. Documents convert their units before they call the ledger, as they do for currency (convergence Q7).
  The unit cannot change after the first entry.
- 1B: one base unit for each unit type, for example mg for all weights. Comparison between items is easy. But steel in
  mg has a unit cost near zero, and the display always needs a conversion.
- 1C: decimal quantities. A fixed number of decimals is the same as a smaller stock unit. A free number of decimals
  needs `NUMERIC` in every table and formula, and it brings back the 4.99998 problem.

## Decision 2: the cost of a receipt

- 2A (recommended): a receipt sends its total value in place of a unit cost. The ledger stores the value and calculates
  the unit cost only for display. The first table then has no differences.
- 2B: a price unit for each item, as in SAP. It makes the error smaller but does not remove it. 1,000.00 for 3,000 kg
  has no exact price for any price unit of 10, 100 or 1,000.
- 2C: more decimals for the unit cost. This also makes the error smaller and does not remove it.

With 2A, FIFO, LIFO and specific costing must use the value of a layer. An issue takes
`remaining value x issued quantity / remaining quantity`, rounded once. The issue that empties the layer takes the rest.
Average cost already works in this way. This is also the correct fix for `acct-zrju.13`.

A simulation compared both rules for FIFO and LIFO with 20,000 random histories and 202,341 issues:

| Rule | Histories that lost value | Largest loss | Largest error of one issue |
|---|---|---|---|
| Share of the layer value | 0 | 0 | 0.000002 |
| Rounded unit cost | 18,200 | 7.86 | 6.13 |

The simulation models the rules. It does not run the code of the ledger.

## Decision 3: the standard cost

A standard cost is a number that the user sets, so there is no total value to send.

- 3A (recommended): keep one whole number of millionths for one stock unit. No value is lost, because every entry uses
  the same number and the purchase variance takes the difference. Only the choice of the number is coarse.
- 3B: add a price unit for standard costs. This permits tiny costs, but `quantity x cost` then needs rounding in every
  standard cost entry and revaluation. Stock of zero can then hold a value.

The step of a standard cost is 0.000001 for one stock unit. The choice of the stock unit controls the error:

| Standard cost of one stock unit | Largest rounding error |
|---|---|
| 0.01 | 0.005% |
| 0.001 | 0.05% |
| 0.0001 | 0.5% |
| 0.00001 | 5% |

## Accepted rules

1. Each item has one stock unit. The ledger stores its name with the item.
2. A quantity is a whole number of stock units. The stock unit is the smallest step in which the item moves.
3. The stock unit cannot change after the first entry of the item. A different unit needs a new item.
4. A document converts its quantity to stock units with the exact factor and rounds once. It keeps its own quantity,
   unit and factor.
5. If a document line arrives in parts, each part is the converted total up to now minus the earlier parts. The last
   part then completes the line exactly. The same rule divides the value.
6. A document line whose quantity rounds to zero stock units fails with an error.
7. A purchase, production or adjustment receipt sends its total value in the currency of the ledger. A transfer receipt
   takes its value from the shipment, as now.
8. The ledger stores that value and posts exactly that value. The unit cost is a rounded number for display.
9. FIFO, LIFO and specific issues take a share of the remaining layer value. The issue that empties a layer takes the
   rest.
10. A standard cost stays a whole number of millionths for one stock unit. A standard cost pool posts the purchase
    variance from the exact value of the receipt.

Rules 1, 3, 7, 8, 9 and 10 change the costing plane. Rules 2, 4, 5 and 6 are input for the port of the document layer,
which is frozen behind `acct-23kd`. Items that are priced by weight and counted in pieces (`acct-0kz`) need a second
quantity, and this paper does not cover them. Rule 7 gives them a correct value already.

## Limits of the evidence

- The SAP, Oracle, NetSuite and Microsoft statements come from their public pages. The code of these systems is closed.
- The SAP statement about a change of the base unit comes from search summaries of support articles and forum answers.
- No page gives the precision of a NetSuite conversion rate.
- The Dynamics 365 pages describe the price unit for prices. They do not describe it for the cost of an item.

## Sources

- SAP: [Material prices](https://learning.sap.com/courses/configuring-core-product-cost-planning/considering-the-material-prices_f131a046-260e-4b89-9ee5-df0091c02ad9),
  [Accounting views](https://blog.sap-press.com/accounting-views-in-the-material-master),
  [Base unit change](https://answers.sap.com/questions/12886621/changing-base-unit-of-material.html)
- Oracle EBS: [Units of measure](https://docs.oracle.com/cd/E26401_01/doc.122/e48820/T291651T291797.htm)
- NetSuite: [Setup](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_N2212143.html),
  [Items](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_N2212390.html),
  [Multiple units](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/chapter_N2211898.html)
- Business Central: [Units](https://learn.microsoft.com/en-us/dynamics365/business-central/inventory-how-setup-units-of-measure),
  [Rounding of the base unit](https://learn.microsoft.com/en-us/dynamics365-release-plan/2021wave2/smb/dynamics365-business-central/rounding-base-unit-measure),
  [Rounding of cost](https://learn.microsoft.com/en-us/dynamics365/business-central/design-details-rounding)
- Dynamics 365: [Price unit](https://learn.microsoft.com/en-us/dynamics365/commerce/price-management),
  [Decimal precision](https://learn.microsoft.com/en-us/dynamics365/fin-ops-core/dev-itpro/extensibility/decimal-point-precision)
- Code: Odoo `1a4b0b3` (`uom_uom.py`, `product_template.py`, `stock_account/models/stock_move.py`), ERPNext `eb62408`
  (`item.py`, `stock_ledger.py`, `uom_conversion_detail.json`), iDempiere `05be584` (`MUOM.java`,
  `MUOMConversion.java`, `MCost.java`), metasfresh `62cc5c7` (`CostPrice.java`, `UOMConversionRate.java`)
