DROP VIEW transfer_circles;
ALTER TABLE pool_settlement DROP COLUMN circle_trx_line_id;
DROP FUNCTION transfer_receipt_value(BIGINT);
DROP FUNCTION transfer_share(BIGINT, BIGINT, BIGINT);
COMMENT ON COLUMN cost_settlement.depletion_trx_line_id IS NULL;
DROP INDEX trx_line_pool_transfer_receipts;
DROP INDEX trx_line_shipment_receipts;
ALTER TABLE trx_line
    DROP CONSTRAINT trx_line_transfer_receipt_qty,
    DROP CONSTRAINT trx_line_shipment,
    DROP COLUMN shipment_line_id;
