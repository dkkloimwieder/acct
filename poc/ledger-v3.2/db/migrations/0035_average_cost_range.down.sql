DROP TRIGGER accounting_period_moves_ranges ON accounting_period;
DROP FUNCTION accounting_period_moves_ranges();
DROP TABLE average_cost_range;
DROP FUNCTION average_cost_range_guard();
DROP FUNCTION request_average_recost(BIGINT[], DATE);
DROP FUNCTION lock_average_settlements(BIGINT[]);
DROP SEQUENCE recost_request_seq;
DROP FUNCTION average_range_start(BIGINT, TIMESTAMPTZ);
DROP TYPE average_range;
ALTER TABLE pool_settlement
    DROP COLUMN resume_value, DROP COLUMN resume_qty, DROP COLUMN resume_at;
