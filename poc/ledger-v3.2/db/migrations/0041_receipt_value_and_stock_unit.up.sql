-- A receipt sends its total value, and each item has one stock unit
-- (acct-zrju.18, acct-zrju.13, design-v3.2 §3.4).

-- 1. The stock unit. Every quantity is a whole number of it, so its name cannot
-- change after the first entry of the item.
ALTER TABLE sku ADD COLUMN stock_unit TEXT CHECK (stock_unit <> '');
UPDATE sku SET stock_unit = 'each';
ALTER TABLE sku ALTER COLUMN stock_unit SET NOT NULL;
COMMENT ON COLUMN sku.stock_unit IS
    'The unit of every quantity of this item: the smallest step in which the item moves. '
    'Documents convert their units to it.';

CREATE FUNCTION sku_keeps_stock_unit() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    -- No new pool can appear, and a submission under way holds a key share lock on
    -- its pool row. So the search below sees every entry.
    LOCK TABLE pool IN SHARE MODE;
    PERFORM 1 FROM pool WHERE sku_id = OLD.id ORDER BY id FOR UPDATE;
    IF EXISTS (SELECT 1 FROM pool p JOIN trx_line t ON t.pool_id = p.id WHERE p.sku_id = OLD.id) THEN
        RAISE EXCEPTION 'StockUnit: item % has entries in the unit %, so the unit cannot change. Create a new item',
            OLD.id, OLD.stock_unit USING ERRCODE = '55000';
    END IF;
    RETURN CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
END
$fn$;
CREATE TRIGGER sku_keeps_stock_unit
    BEFORE UPDATE ON sku
    FOR EACH ROW WHEN (NEW.stock_unit IS DISTINCT FROM OLD.stock_unit)
    EXECUTE FUNCTION sku_keeps_stock_unit();
CREATE TRIGGER sku_with_entries_stays
    BEFORE DELETE ON sku
    FOR EACH ROW EXECUTE FUNCTION sku_keeps_stock_unit();

-- 2. The value of each receipt. An older receipt gets the value that it posted: its
-- receipt leg and its purchase variance. FIFO and LIFO receipts posted nothing.
ALTER TABLE trx_line DROP CONSTRAINT trx_line_value_amount;
ALTER TABLE trx_line DISABLE TRIGGER trx_line_append_only;
UPDATE trx_line t
   SET value_amount = COALESCE(
           (SELECT r.amount
                   + COALESCE((SELECT sum(CASE WHEN v.credit_account = r.credit_account
                                               THEN v.amount ELSE -v.amount END)
                                 FROM posting_line v
                                WHERE v.trx_line_id = t.id AND v.event_type = 'variance'), 0)
              FROM posting_line r
             WHERE r.trx_line_id = t.id AND r.event_type = 'inventory_receipt'),
           t.qty * t.unit_cost)
 WHERE t.qty > 0 AND t.line_type <> 'cost_adjustment_line';
ALTER TABLE trx_line ENABLE TRIGGER trx_line_append_only;
ALTER TABLE trx_line
    ADD CONSTRAINT trx_line_value_amount CHECK (
        CASE WHEN line_type = 'cost_adjustment_line' OR qty < 0 THEN value_amount IS NULL
             WHEN qty > 0 THEN value_amount IS NOT NULL AND value_amount >= 0
             ELSE value_amount IS NULL
                  OR (value_amount <> 0 AND unit_cost = 0
                      AND line_type = 'manual_adjustment_line')
        END);
COMMENT ON COLUMN trx_line.value_amount IS
    'The total value of a receipt, or the signed value of a manual average cost adjustment. '
    'A transfer receipt has the value that it took from its shipment at submission.';
COMMENT ON COLUMN trx_line.unit_cost IS
    'For display: value divided by quantity, rounded. It is the cost itself only on a '
    'standard cost line, and on a FIFO or LIFO issue as its temporary cost.';

-- 3. A draw from a layer records its exact value.
ALTER TABLE cost_layer_consumption RENAME COLUMN unit_cost TO value;
ALTER TABLE cost_layer_consumption
    RENAME CONSTRAINT cost_layer_consumption_unit_cost_check TO cost_layer_consumption_value_check;
ALTER TABLE cost_layer_consumption DISABLE TRIGGER cost_layer_consumption_append_only;
UPDATE cost_layer_consumption SET value = qty * value;
ALTER TABLE cost_layer_consumption ENABLE TRIGGER cost_layer_consumption_append_only;
COMMENT ON COLUMN cost_layer_consumption.value IS
    'The share of the remaining layer value that the depletion took.';

-- 0036's function. Receipts have a value too, so an adjustment is a value with no
-- quantity.
CREATE OR REPLACE FUNCTION average_cost_range_keeps_adjustments() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_sku  BIGINT := CASE WHEN TG_OP = 'DELETE' THEN OLD.sku_id ELSE NEW.sku_id END;
    v_line BIGINT;
BEGIN
    SELECT t.id INTO v_line
      FROM pool p JOIN trx_line t ON t.pool_id = p.id
     WHERE p.sku_id = v_sku AND p.method = 'wac'
       AND t.value_amount IS NOT NULL AND t.qty = 0
       AND average_range_start(v_sku, t.posted_at) IS NULL
     LIMIT 1;
    IF v_line IS NOT NULL THEN
        RAISE EXCEPTION 'AverageRange: item % has the manual cost adjustment % on a date that changes to the moving weighted average',
            v_sku, v_line USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END
$fn$;

-- 0036's view. The unsettled value of a receipt is its exact value.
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
           COALESCE(sum(COALESCE(abs(t.value_amount), abs(t.qty) * t.unit_cost)), 0)::bigint AS unsettled_gross_value
    FROM trx_line t
    WHERE t.pool_id = p.id
      AND t.line_type <> 'cost_adjustment_line'
      AND (ps.settled_through_posted_at IS NULL
           OR (t.posted_at, t.id)
              > (ps.settled_through_posted_at, ps.settled_through_id))
) lag ON true;
