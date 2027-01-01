-- Reopen a closed accounting period (acct-1vur.9, design-v3.2 §7.5).
--
-- ledger_reopen_period() is the one way back from 'closed' to 'open'. The rules
-- are in the transition guard, so a direct UPDATE cannot avoid them:
--
--   1. The latest closed period reopens first. A correction keeps the date of
--      the issue that it corrects, and it can change the cost of every later
--      issue. So no later period can stay closed. The closed-period frontier is
--      the end of the latest closed period, and it goes back one period at a
--      time.
--   2. Each reopen has a record with the actor, the reason and the close that it
--      undoes. The guard looks for the record of exactly this close, so one
--      record never opens a period twice.

CREATE TABLE accounting_period_reopening (
    id           BIGSERIAL PRIMARY KEY,
    period_id    BIGINT NOT NULL REFERENCES accounting_period(id),
    reopened_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    reopened_by  TEXT NOT NULL CHECK (btrim(reopened_by) <> ''),
    reason       TEXT NOT NULL CHECK (btrim(reason) <> ''),
    -- The close that this reopen undoes. NULL if the period was created closed.
    closed_at    TIMESTAMPTZ,
    closed_by    TEXT,
    UNIQUE NULLS NOT DISTINCT (period_id, closed_at)
);

CREATE TRIGGER accounting_period_reopening_append_only
    BEFORE UPDATE OR DELETE ON accounting_period_reopening
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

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

-- The operator message names the function and the order.
CREATE OR REPLACE VIEW recalc_escalations AS
SELECT e.id,
       e.pool_id,
       p.sku_id,
       p.location_id,
       p.method::text                       AS pool_method,
       e.closed_period_id,
       ap.start_date                        AS period_start,
       ap.end_date                          AS period_end,
       e.depletion_trx_line_id              AS exemplar_depletion_id,
       t.posted_at                          AS exemplar_posted_at,
       e.had_settlement,
       e.frozen_unit_cost                   AS exemplar_frozen_unit_cost,
       e.recomputed_unit_cost               AS exemplar_recomputed_unit_cost,
       e.qty                                AS exemplar_qty,
       e.diverging_depletions,
       e.total_value_divergence,
       e.detected_at,
       -- Dates rendered explicitly: format()'s %s applies the session
       -- DateStyle, and a DMY/MDY range is exactly what gets misread when
       -- this is pasted into an incident channel.
       format(
           'Pool %s %s: depletion %s (%s) %s, and re-folds to unit_cost %s over qty %s. '
           '%s depletion(s) diverge, total value divergence %s. '
           'Costing on this pool is HALTED. To repair it, call ledger_reopen_period(period_id, actor, reason) '
           'for each closed period that ends on or after %s, latest first.',
           e.pool_id,
           CASE WHEN e.closed_period_id IS NULL
                THEN 'diverges below the closed-period frontier'
                ELSE format('diverges from closed period %s (%s..%s)', e.closed_period_id,
                            to_char(ap.start_date, 'YYYY-MM-DD'),
                            to_char(ap.end_date, 'YYYY-MM-DD')) END,
           e.depletion_trx_line_id,
           to_char(t.posted_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SSZ'),
           CASE WHEN e.had_settlement
                THEN format('is frozen at unit_cost %s', e.frozen_unit_cost)
                ELSE format('was never authoritatively costed (provisional %s)',
                            e.frozen_unit_cost) END,
           e.recomputed_unit_cost, e.qty,
           e.diverging_depletions, e.total_value_divergence,
           to_char(t.posted_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'))
                                            AS operator_message
  FROM recalc_escalation e
  JOIN pool p                    ON p.id = e.pool_id
  LEFT JOIN accounting_period ap ON ap.id = e.closed_period_id
  JOIN trx_line t                ON t.id = e.depletion_trx_line_id
 WHERE e.resolved_at IS NULL;
