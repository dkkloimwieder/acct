DROP TRIGGER ledger_inbox_isolation ON ledger_inbox;
CREATE TRIGGER ledger_inbox_isolation
    BEFORE INSERT ON ledger_inbox
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();
DROP TRIGGER accounting_period_isolation ON accounting_period;
CREATE TRIGGER accounting_period_isolation
    BEFORE INSERT ON accounting_period
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();
DROP TRIGGER average_cost_range_isolation ON average_cost_range;
DROP TRIGGER sku_isolation ON sku;
