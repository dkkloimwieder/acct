-- The range of a period weighted average is any number of days, or the full
-- accounting period (design-v3.2 §5.1c).

ALTER TYPE average_range RENAME TO average_range_0035;
CREATE TYPE average_range AS ENUM ('moving', 'days', 'period');

-- A day becomes 1 day, and a week becomes 7 days.
ALTER TABLE average_cost_range
    ADD COLUMN range_days INTEGER GENERATED ALWAYS AS (
        CASE average_range WHEN 'day' THEN 1 WHEN 'week' THEN 7 END) STORED;
ALTER TABLE average_cost_range ALTER COLUMN range_days DROP EXPRESSION;
ALTER TABLE average_cost_range
    ALTER COLUMN average_range TYPE average_range
        USING (CASE WHEN average_range IN ('day', 'week') THEN 'days'
                    ELSE average_range::text END)::average_range,
    ADD CONSTRAINT average_cost_range_days
        CHECK (CASE WHEN average_range = 'days'
                    THEN range_days IS NOT NULL AND range_days > 0
                    ELSE range_days IS NULL END);
DROP TYPE average_range_0035;
COMMENT ON COLUMN average_cost_range.range_days IS
    'The number of days in a range. Set only if average_range is days.';

-- The start of the range that holds an entry, or NULL for the moving weighted
-- average. Entries with the same start share one average. The first range starts
-- on the first day of the accounting period, and the last one stops at its end.
-- For dates that no period covers, the day after the previous period counts as
-- the first day. Without a previous period, all those dates form one range.
CREATE OR REPLACE FUNCTION average_range_start(p_sku_id BIGINT, p_at TIMESTAMPTZ) RETURNS TIMESTAMPTZ
LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_day    DATE := (p_at AT TIME ZONE 'UTC')::date;
    v_from   DATE;
    v_range  average_range;
    v_days   INTEGER;
    v_start  DATE;
BEGIN
    SELECT effective_from, average_range, range_days INTO v_from, v_range, v_days
      FROM average_cost_range
     WHERE sku_id = p_sku_id AND effective_from <= v_day
     ORDER BY effective_from DESC LIMIT 1;
    IF v_range IS NULL OR v_range = 'moving' THEN
        RETURN NULL;
    END IF;
    SELECT start_date INTO v_start
      FROM accounting_period WHERE v_day BETWEEN start_date AND end_date;
    IF v_start IS NULL THEN
        SELECT max(end_date) + 1 INTO v_start
          FROM accounting_period WHERE end_date < v_day;
    END IF;
    -- GREATEST ignores a NULL.
    v_start := GREATEST(v_from, v_start);
    IF v_range = 'days' AND isfinite(v_start) THEN
        v_start := v_day - (v_day - v_start) % v_days;
    END IF;
    RETURN v_start::timestamp AT TIME ZONE 'UTC';
END
$fn$;

-- 0035's trigger function. Every range depends on the accounting periods.
CREATE OR REPLACE FUNCTION accounting_period_moves_ranges() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_start  DATE := CASE WHEN TG_OP = 'DELETE' THEN OLD.start_date ELSE NEW.start_date END;
    v_pools  BIGINT[];
BEGIN
    IF NOT EXISTS (SELECT 1 FROM average_cost_range WHERE average_range <> 'moving') THEN
        RETURN NULL;
    END IF;
    LOCK TABLE pool IN SHARE MODE;
    SELECT array_agg(p.id ORDER BY p.id) INTO v_pools
      FROM pool p
     WHERE p.method = 'wac'
       AND EXISTS (SELECT 1 FROM average_cost_range r
                    WHERE r.sku_id = p.sku_id AND r.average_range <> 'moving');
    PERFORM lock_average_settlements(v_pools);
    IF EXISTS (
        SELECT 1 FROM trx_line t
         WHERE t.pool_id = ANY(v_pools)
           AND t.line_type <> 'cost_adjustment_line'
           AND t.posted_at >= (v_start::timestamp AT TIME ZONE 'UTC')
           AND t.posted_at < (SELECT (max(end_date) + 1)::timestamp AT TIME ZONE 'UTC'
                                FROM accounting_period WHERE state = 'closed')
    ) THEN
        RAISE EXCEPTION 'AverageRange: an accounting period that starts on % changes the average cost of closed entries',
            v_start USING ERRCODE = '55000';
    END IF;
    PERFORM request_average_recost(v_pools, v_start);
    RETURN NULL;
END
$fn$;

-- The limits of the ranges move, so the engine costs the pools again.
SELECT request_average_recost(
    (SELECT array_agg(p.id) FROM pool p
      WHERE p.method = 'wac'
        AND EXISTS (SELECT 1 FROM average_cost_range r
                     WHERE r.sku_id = p.sku_id AND r.average_range = 'days')),
    '-infinity');
