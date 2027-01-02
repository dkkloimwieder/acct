//! Kept plans: each statement is parsed and planned once per backend
//! (`SPI_keepplan`, through pgrx's `prepare_mut(..).keep()`) and cached in a
//! `thread_local` slot.
//!
//! The statements have parameters, so one generic plan serves all calls. If the
//! schema changes, the plan cache of Postgres makes a new plan.

use std::cell::RefCell;
use std::thread::LocalKey;

use pgrx::datum::DatumWithOid;
use pgrx::pg_sys::PgOid;
use pgrx::prelude::*;
use pgrx::spi::{OwnedPreparedStatement, SpiTupleTable};

/// The plan of one statement in this backend.
pub(crate) type Slot = RefCell<Option<OwnedPreparedStatement>>;

// Type tags for `oids_of!`. The types of the parameters come from the same
// `IntoDatum::type_oid()` that `.into()` uses for the arguments, so they match.
pub(crate) type Int8 = i64;
pub(crate) type Text = String;
pub(crate) type Int8Arr = Vec<i64>;
pub(crate) type Int8ArrNullable = Vec<Option<i64>>;
pub(crate) type TextArr = Vec<String>;

/// Run a statement that writes, and read its result with `read_rows`.
pub(crate) fn run<R>(
    slot: &'static LocalKey<Slot>,
    sql: &str,
    arg_oids: &[PgOid],
    args: &[DatumWithOid<'_>],
    read_rows: impl FnOnce(SpiTupleTable<'_>) -> Result<R, pgrx::spi::Error>,
) -> Result<R, pgrx::spi::Error> {
    Spi::connect_mut(|client| {
        slot.with_borrow_mut(|plan| -> Result<(), pgrx::spi::Error> {
            if plan.is_none() {
                *plan = Some(client.prepare_mut(sql, arg_oids)?.keep());
            }
            Ok(())
        })?;
        slot.with_borrow(|plan| {
            let plan = plan.as_ref().expect("plan prepared above");
            read_rows(client.update(plan, None, args)?)
        })
    })
}

/// The id in the first row, or None if there is no row.
pub(crate) fn first_id(mut table: SpiTupleTable<'_>) -> Result<Option<i64>, pgrx::spi::Error> {
    table.next().map_or(Ok(None), |row| row.get::<i64>(1))
}
