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

CREATE OR REPLACE FUNCTION average_cost_range_keeps_adjustments() RETURNS trigger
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

COMMENT ON COLUMN cost_layer_consumption.value IS NULL;
ALTER TABLE cost_layer_consumption DISABLE TRIGGER cost_layer_consumption_append_only;
UPDATE cost_layer_consumption SET value = banker_div(value::numeric, qty);
ALTER TABLE cost_layer_consumption ENABLE TRIGGER cost_layer_consumption_append_only;
ALTER TABLE cost_layer_consumption
    RENAME CONSTRAINT cost_layer_consumption_value_check TO cost_layer_consumption_unit_cost_check;
ALTER TABLE cost_layer_consumption RENAME COLUMN value TO unit_cost;

COMMENT ON COLUMN trx_line.unit_cost IS NULL;
ALTER TABLE trx_line DROP CONSTRAINT trx_line_value_amount;
ALTER TABLE trx_line DISABLE TRIGGER trx_line_append_only;
UPDATE trx_line SET value_amount = NULL WHERE qty > 0;
ALTER TABLE trx_line ENABLE TRIGGER trx_line_append_only;
ALTER TABLE trx_line
    ADD CONSTRAINT trx_line_value_amount
        CHECK (value_amount IS NULL
               OR (value_amount <> 0 AND qty = 0 AND unit_cost = 0
                   AND line_type = 'manual_adjustment_line'));
COMMENT ON COLUMN trx_line.value_amount IS
    'The signed value of a manual average cost adjustment. NULL on every other line.';

DROP TRIGGER sku_with_entries_stays ON sku;
DROP TRIGGER sku_keeps_stock_unit ON sku;
DROP FUNCTION sku_keeps_stock_unit();
ALTER TABLE sku DROP COLUMN stock_unit;
