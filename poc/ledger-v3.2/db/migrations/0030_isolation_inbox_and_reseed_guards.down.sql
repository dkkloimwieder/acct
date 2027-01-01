DROP TABLE feed_reseed_pending;
CREATE OR REPLACE FUNCTION ledger_inbox_posted_at_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    -- Redundant with NOT NULL by design: this trigger is the guard that
    -- survives a future schema edit adding a default.
    IF NEW.posted_at IS NULL THEN
        RAISE EXCEPTION
            'PostedAtContract: ledger_inbox.posted_at must be the event''s true business time, not omitted'
            USING ERRCODE = '22004';
    END IF;
    RETURN NEW;
END
$fn$;
DROP TRIGGER cost_settlement_isolation ON cost_settlement;
DROP TRIGGER trx_line_isolation ON trx_line;
DROP FUNCTION require_read_committed();
