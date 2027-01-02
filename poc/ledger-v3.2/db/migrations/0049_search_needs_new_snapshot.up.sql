-- More rules that search after a lock refuse an old snapshot (acct-4q3u,
-- design-v3.2 §7.2).
--
-- These rules take a lock, and then search for entries or for a period that is
-- pending close. Under REPEATABLE READ the search uses the snapshot of the
-- transaction. So it misses what other sessions committed before the lock, and the
-- rule accepts a change that it must refuse. 0030 and 0048 protect the other
-- tables in the same way.

-- The stock unit, and the deletion, of an item with entries.
CREATE TRIGGER sku_isolation
    BEFORE UPDATE OF stock_unit OR DELETE ON sku
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();

-- The average cost range of an item with entries, and the recalculation that a
-- changed range needs.
CREATE TRIGGER average_cost_range_isolation
    BEFORE INSERT OR UPDATE OR DELETE ON average_cost_range
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();

-- The deletion of a period changes the average cost ranges too.
DROP TRIGGER accounting_period_isolation ON accounting_period;
CREATE TRIGGER accounting_period_isolation
    BEFORE INSERT OR UPDATE OR DELETE ON accounting_period
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();

-- An entry that is tried again must not get into a period that is pending close.
DROP TRIGGER ledger_inbox_isolation ON ledger_inbox;
CREATE TRIGGER ledger_inbox_isolation
    BEFORE INSERT OR UPDATE ON ledger_inbox
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();
