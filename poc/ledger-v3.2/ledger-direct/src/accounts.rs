//! The one reader of `posting_account_map` (design-v3.2 §4).

use ledger_core::PostingAccounts;
use pgrx::spi::SpiHeapTupleData;

/// The select list of [`read`], for a query that joins `posting_account_map m`.
pub(crate) const COLUMNS: &str = "m.receipt_debit, m.receipt_credit, \
     m.transfer_debit, m.transfer_credit, m.build_debit, m.build_credit, \
     m.scrap_debit, m.scrap_credit, m.adjustment_debit, m.adjustment_credit, \
     m.revaluation_debit, m.revaluation_credit, m.variance_acct";

/// Read the accounts from the columns that start at `first`. None if the LEFT JOIN
/// found no row.
pub(crate) fn read(
    row: &SpiHeapTupleData<'_>,
    first: usize,
) -> Result<Option<PostingAccounts>, pgrx::spi::Error> {
    if row.get::<i64>(first)?.is_none() {
        return Ok(None);
    }
    let account = |offset: usize| -> Result<i64, pgrx::spi::Error> {
        Ok(row.get(first + offset)?.expect("only variance_acct can be NULL"))
    };
    let pair = |offset| Ok::<_, pgrx::spi::Error>((account(offset)?, account(offset + 1)?));
    Ok(Some(PostingAccounts {
        receipt: pair(0)?,
        transfer: pair(2)?,
        build: pair(4)?,
        scrap: pair(6)?,
        adjustment: pair(8)?,
        revaluation: pair(10)?,
        variance: row.get(first + 12)?,
    }))
}
