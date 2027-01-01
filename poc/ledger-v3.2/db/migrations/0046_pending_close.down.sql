DROP FUNCTION ledger_cancel_close(BIGINT);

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
         OR OLD.state = 'open'    AND NEW.state = 'closed'
         OR OLD.state = 'closing' AND NEW.state = 'closed') THEN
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

    RETURN NEW;
END
$fn$;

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
    RETURN NEW;
END
$fn$;

CREATE OR REPLACE FUNCTION standard_cost_start_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_floor_end DATE;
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
    -- The sentinel of the other period guards (0022).
    PERFORM pg_advisory_xact_lock_shared(32022, 0);
    SELECT max(end_date) INTO v_floor_end
      FROM accounting_period WHERE state = 'closed';
    IF NEW.start_at < ((v_floor_end + 1)::timestamp AT TIME ZONE 'UTC') THEN
        RAISE EXCEPTION
            'PeriodClosed: standard cost start % is at or before the closed-period frontier %',
            NEW.start_at, v_floor_end
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$fn$;

DROP INDEX ledger_inbox_not_posted;
DROP TRIGGER ledger_inbox_isolation ON ledger_inbox;
DROP TRIGGER ledger_inbox_period_again ON ledger_inbox;
DROP TRIGGER ledger_inbox_period ON ledger_inbox;
DROP FUNCTION ledger_inbox_period_guard();
DROP FUNCTION refuse_closed_date(TIMESTAMPTZ);
