-- A manual adjustment of a period weighted average (acct-zrju.16, design-v3.2
-- §5.1c).
--
-- The adjustment adds a value to the range that holds its date. It has no
-- quantity. The engine then gives every issue of the range, and the stock at its
-- end, a share of that value.

ALTER TABLE trx_line ADD COLUMN value_amount BIGINT;
ALTER TABLE trx_line DROP CONSTRAINT trx_line_qty_nonzero;
ALTER TABLE trx_line
    ADD CONSTRAINT trx_line_qty_nonzero
        CHECK (qty <> 0 OR line_type = 'cost_adjustment_line' OR value_amount IS NOT NULL),
    ADD CONSTRAINT trx_line_value_amount
        CHECK (value_amount IS NULL
               OR (value_amount <> 0 AND qty = 0 AND unit_cost = 0
                   AND line_type = 'manual_adjustment_line'));
COMMENT ON COLUMN trx_line.value_amount IS
    'The signed value of a manual average cost adjustment. NULL on every other line.';

-- The engine cannot apply an adjustment if its range has no quantity, or if the
-- value of the range becomes negative. The value then waits here, outside the
-- recalculated stock. unapplied_trx_line_id is the earliest such adjustment. A
-- period cannot close while it holds one.
ALTER TABLE pool_settlement
    ADD COLUMN unapplied_value       BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN unapplied_trx_line_id BIGINT REFERENCES trx_line(id);

-- The moving weighted average has no manual adjustment. So an item cannot
-- change to it on dates that hold one.
CREATE FUNCTION average_cost_range_keeps_adjustments() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_sku  BIGINT := CASE WHEN TG_OP = 'DELETE' THEN OLD.sku_id ELSE NEW.sku_id END;
    v_line BIGINT;
BEGIN
    SELECT t.id INTO v_line
      FROM pool p JOIN trx_line t ON t.pool_id = p.id
     WHERE p.sku_id = v_sku AND p.method = 'wac'
       AND t.value_amount IS NOT NULL
       AND average_range_start(v_sku, t.posted_at) IS NULL
     LIMIT 1;
    IF v_line IS NOT NULL THEN
        RAISE EXCEPTION 'AverageRange: item % has the manual cost adjustment % on a date that changes to the moving weighted average',
            v_sku, v_line USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END
$fn$;

CREATE TRIGGER average_cost_range_keeps_adjustments
    AFTER INSERT OR UPDATE OR DELETE ON average_cost_range
    FOR EACH ROW EXECUTE FUNCTION average_cost_range_keeps_adjustments();

-- 0028's view. The unsettled value includes adjustments.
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
           COALESCE(sum(abs(t.qty) * t.unit_cost + COALESCE(abs(t.value_amount), 0)), 0)::bigint AS unsettled_gross_value
    FROM trx_line t
    WHERE t.pool_id = p.id
      AND t.line_type <> 'cost_adjustment_line'
      AND (ps.settled_through_posted_at IS NULL
           OR (t.posted_at, t.id)
              > (ps.settled_through_posted_at, ps.settled_through_id))
) lag ON true;

-- 0018's gate. An adjustment counts as an append, although it has no quantity.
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
                               WHERE COALESCE((l->>'qty')::bigint, 0) <> 0
                                  OR COALESCE((l->>'value')::bigint, 0) <> 0)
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
