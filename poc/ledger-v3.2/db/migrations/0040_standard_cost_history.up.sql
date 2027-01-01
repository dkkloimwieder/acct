-- Dated standard costs (acct-zrju.11, design-v3.2 §5.1e).
--
-- standard_cost keeps every standard cost with the time from which it is valid.
-- A movement uses the standard cost of its own date. ledger_change_standard_cost()
-- of ledger_direct adds a row and posts the value difference.

-- The row that exists becomes the first standard cost, which is valid for all
-- earlier dates.
ALTER TABLE standard_cost DROP CONSTRAINT standard_cost_pkey;
ALTER TABLE standard_cost RENAME COLUMN updated_at TO created_at;
ALTER TABLE standard_cost
    ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ADD COLUMN start_at TIMESTAMPTZ NOT NULL DEFAULT '-infinity';
COMMENT ON COLUMN standard_cost.start_at IS
    'The time from which the cost is valid. -infinity on the first row of an item and location. '
    'If two rows have the same start, the one with the larger id is valid.';

CREATE UNIQUE INDEX standard_cost_first ON standard_cost (sku_id, location_id)
    WHERE start_at = '-infinity';
CREATE INDEX standard_cost_lookup ON standard_cost (sku_id, location_id, start_at DESC, id DESC);

CREATE FUNCTION standard_cost_at(p_sku_id BIGINT, p_location_id BIGINT, p_at TIMESTAMPTZ)
RETURNS BIGINT
LANGUAGE sql STABLE AS $fn$
    SELECT unit_cost FROM standard_cost
     WHERE sku_id = p_sku_id AND location_id = p_location_id AND start_at <= p_at
     ORDER BY start_at DESC, id DESC LIMIT 1
$fn$;

CREATE TRIGGER standard_cost_append_only
    BEFORE UPDATE OR DELETE ON standard_cost
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();

CREATE FUNCTION standard_cost_start_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
DECLARE
    v_floor_end DATE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM standard_cost
                    WHERE sku_id = NEW.sku_id AND location_id = NEW.location_id
                      AND start_at = '-infinity') THEN
        RAISE EXCEPTION 'StandardCost: the first standard cost of sku_id % at location_id % needs the start -infinity',
            NEW.sku_id, NEW.location_id USING ERRCODE = '22023';
    END IF;
    IF NEW.start_at > clock_timestamp() THEN
        RAISE EXCEPTION 'StandardCost: the start % is in the future', NEW.start_at
            USING ERRCODE = '22023';
    END IF;
    -- The sentinel of the other period guards (0022).
    PERFORM pg_advisory_xact_lock_shared(32022, 0);
    SELECT max(end_date) INTO v_floor_end
      FROM accounting_period WHERE state = 'closed';
    IF NEW.start_at < ((v_floor_end + 1)::timestamp AT TIME ZONE 'UTC') THEN
        RAISE EXCEPTION
            'PeriodClosed: standard cost start % is at or before the closed-period frontier %',
            NEW.start_at, v_floor_end
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$fn$;

CREATE TRIGGER standard_cost_start_guard
    BEFORE INSERT ON standard_cost
    FOR EACH ROW WHEN (NEW.start_at > '-infinity')
    EXECUTE FUNCTION standard_cost_start_guard();

-- A later standard cost needs its revaluation. The check runs at commit, because
-- the revaluation trx carries the id of the row.
CREATE FUNCTION standard_cost_needs_revaluation() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    IF EXISTS (SELECT 1 FROM pool
                WHERE sku_id = NEW.sku_id AND location_id = NEW.location_id AND method = 'std')
       AND NOT EXISTS (SELECT 1 FROM trx
                        WHERE trx_type = 'revaluation_run' AND source_id = NEW.id) THEN
        RAISE EXCEPTION 'StandardCost: sku_id % at location_id % has no revaluation for its new standard cost. Use ledger_change_standard_cost()',
            NEW.sku_id, NEW.location_id USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END
$fn$;

CREATE CONSTRAINT TRIGGER standard_cost_needs_revaluation
    AFTER INSERT ON standard_cost
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW WHEN (NEW.start_at > '-infinity')
    EXECUTE FUNCTION standard_cost_needs_revaluation();

-- A revaluation has a value and no quantity.
ALTER TABLE trx_line DROP CONSTRAINT trx_line_qty_nonzero;
ALTER TABLE trx_line
    ADD CONSTRAINT trx_line_qty_nonzero
        CHECK (qty <> 0 OR line_type IN ('cost_adjustment_line', 'revaluation_line')
               OR value_amount IS NOT NULL),
    ADD CONSTRAINT trx_line_revaluation_qty
        CHECK (line_type <> 'revaluation_line' OR qty = 0);

-- A late entry posts its revaluation on the later start of a standard cost, so
-- the date guard of the corrections (0033) also covers revaluations.
DROP TRIGGER posting_line_correction_guard ON posting_line;
CREATE TRIGGER posting_line_correction_guard
    BEFORE INSERT ON posting_line
    FOR EACH ROW WHEN (NEW.event_type IN ('cost_adjustment', 'revaluation'))
    EXECUTE FUNCTION period_guard_correction();

-- 0038's function. The cost of a standard cost shipment is the standard cost of
-- its own date, also if that one changed after the shipment.
CREATE OR REPLACE FUNCTION transfer_share(p_shipment_line_id BIGINT, p_before BIGINT, p_qty BIGINT)
RETURNS BIGINT
LANGUAGE sql STABLE AS $fn$
    SELECT banker_div(s.value * (p_before + p_qty), s.qty) - banker_div(s.value * p_before, s.qty)
      FROM (SELECT -t.qty AS qty,
                   CASE WHEN p.method = 'std'
                        THEN standard_cost_at(p.sku_id, p.location_id, t.posted_at)::numeric * -t.qty
                        ELSE COALESCE((SELECT cs.authoritative_value FROM cost_settlement cs
                                        WHERE cs.depletion_trx_line_id = t.id
                                        ORDER BY cs.recalc_generation DESC LIMIT 1),
                                      (SELECT g.amount FROM posting_line g
                                        WHERE g.trx_line_id = t.id
                                          AND g.event_type = 'inventory_depletion'),
                                      t.unit_cost * -t.qty)::numeric
                   END AS value
              FROM trx_line t JOIN pool p ON p.id = t.pool_id
             WHERE t.id = p_shipment_line_id) s
$fn$;
