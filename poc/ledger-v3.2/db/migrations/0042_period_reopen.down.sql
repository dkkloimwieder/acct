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
           'Costing on this pool is HALTED. Repair requires reopening %s (acct-1vur.9).',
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
           COALESCE('period ' || e.closed_period_id, 'the affected closed period(s)'))
                                            AS operator_message
  FROM recalc_escalation e
  JOIN pool p                    ON p.id = e.pool_id
  LEFT JOIN accounting_period ap ON ap.id = e.closed_period_id
  JOIN trx_line t                ON t.id = e.depletion_trx_line_id
 WHERE e.resolved_at IS NULL;

CREATE OR REPLACE FUNCTION accounting_period_transition_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.state = 'closed' THEN
            RAISE EXCEPTION
                'PeriodClosed: accounting_period % is closed and cannot be deleted', OLD.id
                USING ERRCODE = '55000';
        END IF;
        RETURN OLD;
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

DROP TABLE accounting_period_reopening;
