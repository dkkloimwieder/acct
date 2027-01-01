-- Three guards for failures that were silent (design-v3.2 §3a, §6, §7).

-- 1. The closed-period guards (0024) lock a sentinel and then read
-- accounting_period. That is sound only if the read takes a new snapshot
-- after the lock. REPEATABLE READ and SERIALIZABLE keep the snapshot from
-- transaction start, which can predate a close, and the guard then admits a
-- row into a closed period. ledger_close_period and the recalc entry points
-- carry the same check.
CREATE FUNCTION require_read_committed() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    IF current_setting('transaction_isolation') IN ('repeatable read', 'serializable') THEN
        RAISE EXCEPTION 'IsolationLevel: writes to % require READ COMMITTED', TG_TABLE_NAME
            USING ERRCODE = '0A000';
    END IF;
    RETURN NULL;
END
$fn$;

CREATE TRIGGER trx_line_isolation BEFORE INSERT ON trx_line
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();
CREATE TRIGGER cost_settlement_isolation BEFORE INSERT ON cost_settlement
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();

-- 2. The staging drain reads posted_at as epoch microseconds, which fails for
-- an infinite value and would fail every claim that includes the row.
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
    IF NOT isfinite(NEW.posted_at) THEN
        RAISE EXCEPTION
            'PostedAtContract: ledger_inbox.posted_at must be finite, got %', NEW.posted_at
            USING ERRCODE = '22008';
    END IF;
    RETURN NEW;
END
$fn$;

-- 3. A row here means that the feed slot was created and ledger_feed_reseed()
-- did not commit yet. The consumer writes it before it creates the slot and
-- deletes it in the reseed transaction, so a failed reseed runs again on the
-- next start. This is a flag, not a stream position: the slot remains the
-- only cursor.
CREATE TABLE feed_reseed_pending (
    owed BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (owed)
);
