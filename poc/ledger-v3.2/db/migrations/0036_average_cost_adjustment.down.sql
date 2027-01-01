-- Restore the bodies of 0018 and 0028.
CREATE OR REPLACE FUNCTION ledger_inbox_backpressure_gate() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    v_pool BIGINT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM recalc_backpressure) THEN
        RETURN NEW;
    END IF;
    BEGIN
        SELECT bp.pool_id INTO v_pool
          FROM recalc_backpressure bp
         WHERE bp.pool_id IN (SELECT (l->>'pool_id')::bigint
                                FROM jsonb_array_elements(NEW.lines) AS l
                               WHERE COALESCE((l->>'qty')::bigint, 0) <> 0)
         LIMIT 1;
    EXCEPTION WHEN OTHERS THEN
        RETURN NEW;
    END;
    IF v_pool IS NOT NULL THEN
        RAISE EXCEPTION 'ledger_inbox: pool % is backpressure-throttled (unsettled backlog over bound)', v_pool
            USING ERRCODE = '53400';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE VIEW recalc_pool_lag AS
SELECT p.id AS pool_id,
       ps.recalc_generation,
       ps.settled_through_posted_at,
       ps.settled_through_id,
       ps.recost_floor_posted_at,
       ps.recost_floor_id,
       q.enqueued_at AS dirty_since,
       tip.posted_at AS tip_posted_at,
       tip.id        AS tip_id,
       lag.unsettled_events,
       lag.unsettled_gross_value,
       (SELECT e.closed_period_id FROM recalc_escalation e
         WHERE e.pool_id = p.id AND e.resolved_at IS NULL) AS halted_by_closed_period
FROM pool p
LEFT JOIN pool_settlement ps ON ps.pool_id = p.id
LEFT JOIN recalc_queue q ON q.pool_id = p.id
LEFT JOIN LATERAL (
    SELECT t.posted_at, t.id
    FROM trx_line t
    WHERE t.pool_id = p.id
      AND t.line_type <> 'cost_adjustment_line'
    ORDER BY t.posted_at DESC, t.id DESC
    LIMIT 1
) tip ON true
LEFT JOIN LATERAL (
    SELECT count(*) AS unsettled_events,
           COALESCE(sum(abs(t.qty) * t.unit_cost), 0)::bigint AS unsettled_gross_value
    FROM trx_line t
    WHERE t.pool_id = p.id
      AND t.line_type <> 'cost_adjustment_line'
      AND (ps.settled_through_posted_at IS NULL
           OR (t.posted_at, t.id)
              > (ps.settled_through_posted_at, ps.settled_through_id))
) lag ON true;

DROP TRIGGER average_cost_range_keeps_adjustments ON average_cost_range;
DROP FUNCTION average_cost_range_keeps_adjustments();
ALTER TABLE pool_settlement DROP COLUMN unapplied_trx_line_id, DROP COLUMN unapplied_value;
ALTER TABLE trx_line DROP CONSTRAINT trx_line_value_amount, DROP CONSTRAINT trx_line_qty_nonzero;
ALTER TABLE trx_line DROP COLUMN value_amount;
ALTER TABLE trx_line ADD CONSTRAINT trx_line_qty_nonzero
    CHECK (qty <> 0 OR line_type = 'cost_adjustment_line');
