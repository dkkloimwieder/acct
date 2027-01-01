-- The range of a weighted average (acct-zrju.16, design-v3.2 §5.1c).
--
-- An average cost item uses the moving weighted average, or one average for each
-- day, week or accounting period. The choice belongs to the item, not to the
-- location. An item without a row uses the moving weighted average.

CREATE TYPE average_range AS ENUM ('moving', 'day', 'week', 'period');

CREATE TABLE average_cost_range (
    sku_id          BIGINT NOT NULL,
    -- '-infinity' is the first choice, before the item has an entry.
    effective_from  DATE NOT NULL,
    average_range   average_range NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sku_id, effective_from)
);

-- The start of the range that holds an entry, or NULL for the moving weighted
-- average. Entries with the same start share one average. A week starts on
-- Monday. A range never crosses the start or the end of an accounting period.
-- Dates that no period covers form one range, from the end of the previous
-- period to the start of the next one.
CREATE FUNCTION average_range_start(p_sku_id BIGINT, p_at TIMESTAMPTZ) RETURNS TIMESTAMPTZ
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

-- The checkpoint of a pool whose last range is still open. A later entry of the
-- range changes every issue in it, so the next pass reads the stream again from
-- resume_at, with this stock. NULL means that the next pass starts after
-- settled_through_*, with settled_qty and settled_value.
ALTER TABLE pool_settlement
    ADD COLUMN resume_at    TIMESTAMPTZ,
    ADD COLUMN resume_qty   BIGINT NOT NULL DEFAULT 0 CHECK (resume_qty >= 0),
    ADD COLUMN resume_value BIGINT NOT NULL DEFAULT 0 CHECK (resume_value >= 0);

-- Each request for a full recalculation gets its own floor id. A pass clears a
-- floor only if it is the floor that the pass claimed. So a pass that read the
-- old ranges cannot clear the request.
CREATE SEQUENCE recost_request_seq;

-- Lock the settlement row of each pool, as the feed does. A pass that is about
-- to publish a result commits first, or waits and then finds the new floor.
CREATE FUNCTION lock_average_settlements(p_pools BIGINT[]) RETURNS void
LANGUAGE sql AS $fn$
    INSERT INTO pool_settlement (pool_id)
    SELECT u.id FROM unnest(p_pools) AS u(id) ORDER BY u.id
    ON CONFLICT (pool_id) DO UPDATE SET pool_id = EXCLUDED.pool_id WHERE false
$fn$;

-- Make the engine cost the whole stream again, for pools that have entries on or
-- after p_from. Floors before marks, as in the feed.
CREATE FUNCTION request_average_recost(p_pools BIGINT[], p_from DATE) RETURNS void
LANGUAGE plpgsql AS $fn$
DECLARE
    v_pools BIGINT[];
BEGIN
    SELECT array_agg(u.id ORDER BY u.id) INTO v_pools
      FROM unnest(p_pools) AS u(id)
     WHERE EXISTS (SELECT 1 FROM trx_line t
                    WHERE t.pool_id = u.id
                      AND t.line_type <> 'cost_adjustment_line'
                      AND t.posted_at >= (p_from::timestamp AT TIME ZONE 'UTC'));
    IF v_pools IS NULL THEN
        RETURN;
    END IF;
    UPDATE pool_settlement
       SET recost_floor_posted_at = '-infinity',
           recost_floor_id = -nextval('recost_request_seq')
     WHERE pool_id = ANY(v_pools);
    INSERT INTO recalc_queue (pool_id) SELECT unnest(v_pools)
    ON CONFLICT (pool_id) DO NOTHING;
END
$fn$;

-- The range of an item can change only on the first day of an open accounting
-- period. The first choice is free while the item has no entry. The rule covers
-- a new row, a changed row and a deleted row.
CREATE FUNCTION average_cost_range_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_row    average_cost_range := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
    v_pools  BIGINT[];
BEGIN
    IF TG_OP = 'UPDATE'
       AND (OLD.sku_id, OLD.effective_from) <> (NEW.sku_id, NEW.effective_from) THEN
        RAISE EXCEPTION 'AverageRange: the item and the date of a range cannot change'
            USING ERRCODE = '55000', HINT = 'Delete the row and insert a new one.';
    END IF;
    -- A pool that a concurrent transaction creates waits, so that it cannot be
    -- costed with the old range.
    LOCK TABLE pool IN SHARE MODE;
    SELECT array_agg(id ORDER BY id) INTO v_pools
      FROM pool WHERE sku_id = v_row.sku_id AND method = 'wac';
    PERFORM lock_average_settlements(v_pools);

    -- These reads come after the locks, so they see the result of a close.
    IF v_row.effective_from = '-infinity' THEN
        IF EXISTS (SELECT 1 FROM trx_line WHERE pool_id = ANY(v_pools)) THEN
            RAISE EXCEPTION 'AverageRange: item % has entries, so its range can change only on the first day of an open accounting period',
                v_row.sku_id USING ERRCODE = '55000';
        END IF;
    ELSIF NOT EXISTS (SELECT 1 FROM accounting_period
                       WHERE start_date = v_row.effective_from AND state = 'open')
       OR v_row.effective_from <= (SELECT max(end_date) FROM accounting_period
                                    WHERE state = 'closed') THEN
        RAISE EXCEPTION 'AverageRange: % is not the first day of an open accounting period',
            v_row.effective_from USING ERRCODE = '55000';
    END IF;
    PERFORM request_average_recost(v_pools, v_row.effective_from);
    RETURN v_row;
END
$fn$;

CREATE TRIGGER average_cost_range_guard
    BEFORE INSERT OR UPDATE OR DELETE ON average_cost_range
    FOR EACH ROW EXECUTE FUNCTION average_cost_range_guard();

-- A new or deleted accounting period moves the limits of the ranges on its dates.
CREATE FUNCTION accounting_period_moves_ranges() RETURNS trigger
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

CREATE TRIGGER accounting_period_moves_ranges
    AFTER INSERT OR DELETE ON accounting_period
    FOR EACH ROW EXECUTE FUNCTION accounting_period_moves_ranges();
