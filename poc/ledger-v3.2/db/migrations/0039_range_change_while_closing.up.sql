-- A period that did not pass its close gate has the state 'closing'. It still
-- takes entries, so the range of an item can still change from its first day. A
-- change of the range is the way out of a circle of transfers, which a close
-- reports (acct-zrju.15, design-v3.2 §5.1d).
CREATE OR REPLACE FUNCTION average_cost_range_guard() RETURNS trigger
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
                       WHERE start_date = v_row.effective_from AND state <> 'closed')
       OR v_row.effective_from <= (SELECT max(end_date) FROM accounting_period
                                    WHERE state = 'closed') THEN
        RAISE EXCEPTION 'AverageRange: % is not the first day of an open accounting period',
            v_row.effective_from USING ERRCODE = '55000';
    END IF;
    PERFORM request_average_recost(v_pools, v_row.effective_from);
    RETURN v_row;
END
$fn$;
