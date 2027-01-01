-- A transfer receipt takes its cost from its shipment (acct-zrju.15, design-v3.2
-- §5.1d).

-- The shipment line that a transfer receipt receives.
ALTER TABLE trx_line
    ADD COLUMN shipment_line_id BIGINT REFERENCES trx_line(id),
    ADD CONSTRAINT trx_line_shipment
        CHECK ((shipment_line_id IS NOT NULL) = (line_type = 'transfer_receipt_line')),
    ADD CONSTRAINT trx_line_transfer_receipt_qty
        CHECK (line_type <> 'transfer_receipt_line' OR qty > 0);
COMMENT ON COLUMN trx_line.shipment_line_id IS
    'The transfer_shipment_line that a transfer_receipt_line receives. NULL on every other line.';
CREATE INDEX trx_line_shipment_receipts ON trx_line (shipment_line_id, id)
    WHERE shipment_line_id IS NOT NULL;
CREATE INDEX trx_line_pool_transfer_receipts ON trx_line (pool_id, posted_at)
    WHERE shipment_line_id IS NOT NULL;

COMMENT ON COLUMN cost_settlement.depletion_trx_line_id IS
    'The line whose cost this row records: a depletion, or a transfer receipt whose shipment changed.';

-- The value that the next p_qty units of a shipment carry, after p_before units
-- of it arrived. The shares of a complete transfer add up to the cost of the
-- shipment. That cost is the latest one of the recalc engine, else the posted
-- one, else the observed one.
CREATE FUNCTION transfer_share(p_shipment_line_id BIGINT, p_before BIGINT, p_qty BIGINT)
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

-- The value of a transfer receipt that is in the ledger.
CREATE FUNCTION transfer_receipt_value(p_receipt_line_id BIGINT) RETURNS BIGINT
LANGUAGE sql STABLE AS $fn$
    SELECT transfer_share(r.shipment_line_id,
                          (SELECT COALESCE(sum(e.qty), 0)::bigint FROM trx_line e
                            WHERE e.shipment_line_id = r.shipment_line_id AND e.id < r.id),
                          r.qty)
      FROM trx_line r WHERE r.id = p_receipt_line_id
$fn$;

-- Set if the last pass stopped, because the cost of the pool depends on a circle
-- of transfers: one receipt of that circle.
ALTER TABLE pool_settlement
    ADD COLUMN circle_trx_line_id BIGINT REFERENCES trx_line(id);

CREATE VIEW transfer_circles AS
SELECT ps.pool_id, p.sku_id, p.location_id, ps.circle_trx_line_id,
       t.pool_id AS circle_pool_id, t.posted_at AS circle_posted_at
  FROM pool_settlement ps
  JOIN pool p ON p.id = ps.pool_id
  JOIN trx_line t ON t.id = ps.circle_trx_line_id;
