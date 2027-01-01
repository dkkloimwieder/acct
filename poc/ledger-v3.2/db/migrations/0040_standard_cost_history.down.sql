CREATE OR REPLACE FUNCTION transfer_share(p_shipment_line_id BIGINT, p_before BIGINT, p_qty BIGINT)
RETURNS BIGINT
LANGUAGE sql STABLE AS $fn$
    SELECT banker_div(s.value * (p_before + p_qty), s.qty) - banker_div(s.value * p_before, s.qty)
      FROM (SELECT -t.qty AS qty,
                   COALESCE((SELECT cs.authoritative_value FROM cost_settlement cs
                              WHERE cs.depletion_trx_line_id = t.id
                              ORDER BY cs.recalc_generation DESC LIMIT 1),
                            (SELECT p.amount FROM posting_line p
                              WHERE p.trx_line_id = t.id
                                AND p.event_type = 'inventory_depletion'),
                            t.unit_cost * -t.qty)::numeric AS value
              FROM trx_line t WHERE t.id = p_shipment_line_id) s
$fn$;

DROP TRIGGER posting_line_correction_guard ON posting_line;
CREATE TRIGGER posting_line_correction_guard
    BEFORE INSERT ON posting_line
    FOR EACH ROW WHEN (NEW.event_type = 'cost_adjustment')
    EXECUTE FUNCTION period_guard_correction();

ALTER TABLE trx_line
    DROP CONSTRAINT trx_line_revaluation_qty,
    DROP CONSTRAINT trx_line_qty_nonzero,
    ADD CONSTRAINT trx_line_qty_nonzero
        CHECK (qty <> 0 OR line_type = 'cost_adjustment_line' OR value_amount IS NOT NULL);

DROP TRIGGER standard_cost_needs_revaluation ON standard_cost;
DROP FUNCTION standard_cost_needs_revaluation();
DROP TRIGGER standard_cost_start_guard ON standard_cost;
DROP FUNCTION standard_cost_start_guard();
DROP TRIGGER standard_cost_append_only ON standard_cost;
DROP FUNCTION standard_cost_at(BIGINT, BIGINT, TIMESTAMPTZ);

-- The old table has one cost for each item and location: the newest one.
DELETE FROM standard_cost s USING standard_cost n
 WHERE n.sku_id = s.sku_id AND n.location_id = s.location_id
   AND (n.start_at, n.id) > (s.start_at, s.id);
DROP INDEX standard_cost_lookup;
DROP INDEX standard_cost_first;
ALTER TABLE standard_cost
    DROP COLUMN id,
    DROP COLUMN start_at,
    ADD PRIMARY KEY (sku_id, location_id);
ALTER TABLE standard_cost RENAME COLUMN created_at TO updated_at;
