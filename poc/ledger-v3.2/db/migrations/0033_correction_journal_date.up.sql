-- The journal date of a cost correction (acct-1vur.17, design-v3.2 §3a).
--
-- A correction belongs to the period of the issue that it corrects, so the
-- engine dates its posting_line on the issue, and the close sweep dates its
-- residue in the last instant of the period that it closes. The trx and
-- trx_line of a correction keep the time of the run.
--
-- period_guard_trx_line exempts cost_adjustment_line, because that row carries
-- the time of the run. This guard therefore protects the journal date itself:
-- no correction can land at or before the closed-period frontier. Every closed
-- period ends at or before the frontier, so one comparison is enough.
--
-- The guard takes the same shared sentinel as the other two period guards. The
-- engine's settlement insert takes it later in the same transaction anyway, so
-- this adds no new lock.

CREATE FUNCTION period_guard_correction() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_floor_end DATE;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(32022, 0);
    SELECT max(end_date) INTO v_floor_end
      FROM accounting_period WHERE state = 'closed';
    IF v_floor_end IS NOT NULL
       AND NEW.posted_at < ((v_floor_end + 1)::timestamp AT TIME ZONE 'UTC') THEN
        RAISE EXCEPTION
            'PeriodClosed: cost correction dated % is at or before the closed-period frontier %',
            NEW.posted_at, v_floor_end
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$fn$;

CREATE TRIGGER posting_line_correction_guard
    BEFORE INSERT ON posting_line
    FOR EACH ROW WHEN (NEW.event_type = 'cost_adjustment')
    EXECUTE FUNCTION period_guard_correction();

COMMENT ON COLUMN posting_line.posted_at IS
    'The accounting date of the journal row. A cost correction carries the date '
    'of the issue that it corrects, and a close residue carries the last instant '
    'of the closed period. The time of the run is created_at, and the posted_at '
    'of the correction''s trx and trx_line. See design-v3.2 §3a.';
