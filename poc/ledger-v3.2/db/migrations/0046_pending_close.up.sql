-- A period that is pending close takes no new entry (acct-1vur.18, design-v3.2
-- §7.1).
--
-- A close has two parts. First the period changes to 'closing', which is its
-- pending close. From then on, a caller cannot submit an entry with a date in or
-- before that period, directly or through ledger_inbox. Then the close posts the
-- entries that wait in ledger_inbox. No other entry can follow them, so the period
-- closes with all its entries.

-- Fails if p_at is a closed date, or a date of a period that is pending close. The
-- caller holds the shared side of the sentinel (32022, 0) until it commits. A
-- pending close takes the exclusive side, so it waits for each entry that passed
-- this test before.
CREATE FUNCTION refuse_closed_date(p_at TIMESTAMPTZ) RETURNS void
LANGUAGE plpgsql AS $fn$
DECLARE
    v_id    BIGINT;
    v_state TEXT;
    v_end   DATE;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(32022, 0);
    SELECT id, state, end_date INTO v_id, v_state, v_end
      FROM accounting_period
     WHERE state IN ('closing', 'closed')
       AND p_at < ((end_date + 1)::timestamp AT TIME ZONE 'UTC')
     ORDER BY state = 'closed' DESC, end_date DESC LIMIT 1;
    IF v_state = 'closed' THEN
        RAISE EXCEPTION 'PeriodClosed: % is at or before the closed-period frontier %', p_at, v_end
            USING ERRCODE = '55000';
    ELSIF v_state = 'closing' THEN
        RAISE EXCEPTION 'PeriodClosing: % is in or before accounting_period %, which is pending close', p_at, v_id
            USING ERRCODE = '55000',
                  HINT = 'Wait for the end of the close, or stop it with ledger_cancel_close().';
    END IF;
END
$fn$;

CREATE FUNCTION ledger_inbox_period_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    PERFORM refuse_closed_date(NEW.posted_at);
    RETURN NEW;
END
$fn$;

CREATE TRIGGER ledger_inbox_period
    BEFORE INSERT ON ledger_inbox
    FOR EACH ROW EXECUTE FUNCTION ledger_inbox_period_guard();
CREATE TRIGGER ledger_inbox_period_again
    BEFORE UPDATE ON ledger_inbox
    FOR EACH ROW WHEN (NEW.status = 'pending'
                       AND (OLD.status, OLD.posted_at) IS DISTINCT FROM (NEW.status, NEW.posted_at))
    EXECUTE FUNCTION ledger_inbox_period_guard();

-- The test reads accounting_period after the lock, so it needs a new snapshot
-- (0030).
CREATE TRIGGER ledger_inbox_isolation
    BEFORE INSERT ON ledger_inbox
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();

-- The close reads the entries that are not posted, by date.
CREATE INDEX ledger_inbox_not_posted ON ledger_inbox (posted_at)
    WHERE status IN ('pending', 'failed');

-- A change of a standard cost posts entries on its start and on later dates.
CREATE OR REPLACE FUNCTION standard_cost_start_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM standard_cost
                    WHERE sku_id = NEW.sku_id AND location_id = NEW.location_id
                      AND start_at = '-infinity') THEN
        RAISE EXCEPTION 'StandardCost: the first standard cost of sku_id % at location_id % needs the start -infinity',
            NEW.sku_id, NEW.location_id USING ERRCODE = '22023';
    END IF;
    IF NEW.start_at > clock_timestamp() THEN
        RAISE EXCEPTION 'StandardCost: the start % is in the future', NEW.start_at
            USING ERRCODE = '22023';
    END IF;
    PERFORM refuse_closed_date(NEW.start_at);
    RETURN NEW;
END
$fn$;

-- No period starts as pending close, because only the transition below waits for
-- the entries that are being saved.
CREATE OR REPLACE FUNCTION accounting_period_creation_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_frontier DATE;
BEGIN
    -- The shared side of the lock that every close and every reopen holds. The
    -- fence (32022, 0) is not enough. A close reads the order of the periods
    -- before it takes the fence, so it can miss a period that commits between
    -- the two.
    PERFORM pg_advisory_xact_lock_shared(32021, 0);

    SELECT max(end_date) INTO v_frontier FROM accounting_period WHERE state = 'closed';
    IF NEW.start_date <= v_frontier THEN
        RAISE EXCEPTION
            'PeriodClosed: accounting_period % starts on %, at or before the closed-period frontier %. To create it, reopen the later periods first',
            NEW.id, NEW.start_date, v_frontier
            USING ERRCODE = '55000';
    END IF;
    IF NEW.state = 'closing' THEN
        RAISE EXCEPTION 'PeriodClosing: accounting_period % cannot start as pending close', NEW.id
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$fn$;

-- The states are open -> closing -> closed. A pending close can also go back to
-- open. A period cannot go from open to closed directly, because that skips the
-- entries in ledger_inbox.
CREATE OR REPLACE FUNCTION accounting_period_transition_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_latest BIGINT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.state = 'closed' THEN
            RAISE EXCEPTION
                'PeriodClosed: accounting_period % is closed and cannot be deleted', OLD.id
                USING ERRCODE = '55000';
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.state = 'closed' AND NEW.state = 'open'
       AND (NEW.id, NEW.start_date, NEW.end_date) = (OLD.id, OLD.start_date, OLD.end_date)
       AND NEW.closed_at IS NULL AND NEW.closed_by IS NULL
       AND EXISTS (SELECT 1 FROM accounting_period_reopening r
                    WHERE r.period_id = OLD.id
                      AND r.closed_at IS NOT DISTINCT FROM OLD.closed_at) THEN
        SELECT id INTO v_latest FROM accounting_period
         WHERE state = 'closed' AND start_date > OLD.start_date
         ORDER BY start_date DESC LIMIT 1;
        IF v_latest IS NOT NULL THEN
            RAISE EXCEPTION
                'PeriodReopen: accounting_period % cannot reopen while a later period is closed. Reopen accounting_period % first',
                OLD.id, v_latest
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF OLD.state = 'closed' THEN
        RAISE EXCEPTION
            'PeriodClosed: accounting_period % is closed and cannot be modified', OLD.id
            USING ERRCODE = '55000';
    END IF;

    IF NOT (OLD.state = 'open'    AND NEW.state = 'closing'
         OR OLD.state = 'closing' AND NEW.state IN ('open', 'closed')) THEN
        RAISE EXCEPTION
            'PeriodClosed: accounting_period % may not transition % -> %',
            OLD.id, OLD.state, NEW.state
            USING ERRCODE = '55000';
    END IF;

    -- Only the state and the close stamp change. Moved dates can put the period
    -- before the frontier, and they change what a pending close covers.
    IF (NEW.id, NEW.start_date, NEW.end_date) IS DISTINCT FROM (OLD.id, OLD.start_date, OLD.end_date) THEN
        RAISE EXCEPTION
            'PeriodClosed: the id and the dates of accounting_period % cannot change', OLD.id
            USING ERRCODE = '55000';
    END IF;

    -- Wait for the entries that are being saved now. They passed the test of
    -- refuse_closed_date() or of the trx_line guard while the period was open.
    -- Later entries wait for this transaction, and then they see 'closing'.
    IF NEW.state = 'closing' THEN
        PERFORM pg_advisory_xact_lock(32022, 0);
    END IF;

    RETURN NEW;
END
$fn$;

-- Stop a pending close, so that the period takes entries again. Returns false if
-- the period is not pending close.
CREATE FUNCTION ledger_cancel_close(p_period_id BIGINT) RETURNS boolean
LANGUAGE plpgsql AS $fn$
BEGIN
    -- The lock that every close holds, so no close of this period runs now.
    PERFORM pg_advisory_xact_lock(32021, 0);
    UPDATE accounting_period SET state = 'open' WHERE id = p_period_id AND state = 'closing';
    RETURN FOUND;
END
$fn$;
