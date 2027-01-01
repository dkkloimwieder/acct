-- A number of days other than 1 and 7 has no equivalent in 0035. The NOT NULL
-- constraint then stops this script.
ALTER TYPE average_range RENAME TO average_range_0037;
CREATE TYPE average_range AS ENUM ('moving', 'day', 'week', 'period');
ALTER TABLE average_cost_range DROP CONSTRAINT average_cost_range_days;
ALTER TABLE average_cost_range
    ALTER COLUMN average_range TYPE average_range
        USING (CASE WHEN average_range <> 'days' THEN average_range::text
                    WHEN range_days = 1 THEN 'day'
                    WHEN range_days = 7 THEN 'week' END)::average_range;
ALTER TABLE average_cost_range DROP COLUMN range_days;
DROP TYPE average_range_0037;

-- Restore the bodies of 0035.
CREATE OR REPLACE FUNCTION average_range_start(p_sku_id BIGINT, p_at TIMESTAMPTZ) RETURNS TIMESTAMPTZ
LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_day    DATE := (p_at AT TIME ZONE 'UTC')::date;
    v_from   DATE;
    v_range  average_range;
    v_start  DATE;
BEGIN
    SELECT effective_from, average_range INTO v_from, v_range
      FROM average_cost_range
     WHERE sku_id = p_sku_id AND effective_from <= v_day
     ORDER BY effective_from DESC LIMIT 1;
    IF v_range IS NULL OR v_range = 'moving' THEN
        RETURN NULL;
    END IF;
    IF v_range = 'day' THEN
        RETURN v_day::timestamp AT TIME ZONE 'UTC';
    END IF;
    SELECT start_date INTO v_start
      FROM accounting_period WHERE v_day BETWEEN start_date AND end_date;
    IF v_start IS NULL THEN
        SELECT max(end_date) + 1 INTO v_start
          FROM accounting_period WHERE end_date < v_day;
    END IF;
    -- GREATEST ignores a NULL.
    RETURN GREATEST(v_from, v_start,
                    CASE WHEN v_range = 'week'
                         THEN date_trunc('week', v_day::timestamp)::date END
                   )::timestamp AT TIME ZONE 'UTC';
END
$fn$;

CREATE OR REPLACE FUNCTION accounting_period_moves_ranges() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_start  DATE := CASE WHEN TG_OP = 'DELETE' THEN OLD.start_date ELSE NEW.start_date END;
    v_pools  BIGINT[];
BEGIN
    IF NOT EXISTS (SELECT 1 FROM average_cost_range
                    WHERE average_range IN ('week', 'period')) THEN
        RETURN NULL;
    END IF;
    LOCK TABLE pool IN SHARE MODE;
    SELECT array_agg(p.id ORDER BY p.id) INTO v_pools
      FROM pool p
     WHERE p.method = 'wac'
       AND EXISTS (SELECT 1 FROM average_cost_range r
                    WHERE r.sku_id = p.sku_id AND r.average_range IN ('week', 'period'));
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

SELECT request_average_recost(
    (SELECT array_agg(p.id) FROM pool p
      WHERE p.method = 'wac'
        AND EXISTS (SELECT 1 FROM average_cost_range r
                     WHERE r.sku_id = p.sku_id AND r.average_range IN ('day', 'week'))),
    '-infinity');
