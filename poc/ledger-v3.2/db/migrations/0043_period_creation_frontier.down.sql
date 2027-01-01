DROP TRIGGER accounting_period_isolation ON accounting_period;
DROP TRIGGER accounting_period_creation ON accounting_period;
DROP FUNCTION accounting_period_creation_guard();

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

    RETURN NEW;
END
$fn$;
