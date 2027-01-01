-- The recalc engine assigns the final cost of average cost issues
-- (acct-1vur.16, design-v3.2 §5.1b).
--
-- The hot path posts an average cost issue at an estimate, from the average in
-- arrival order. The engine replays the pool in business order and posts the
-- difference.

-- The one definition of which pools the engine costs. The engine, the feed, the
-- close gate and the gauges all use it. ledger-direct has the same list in
-- recalc::recalculated.
CREATE FUNCTION recalc_owns(method pool_method) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $fn$
    SELECT method IN ('fifo', 'lifo', 'wac')
$fn$;

-- The value that the journal carries for a depletion. An average cost issue
-- costs an exact value, which is not always a whole unit cost times the
-- quantity. So the engine compares and posts values, and the two unit costs are
-- for display.
ALTER TABLE cost_settlement
    ADD COLUMN authoritative_value BIGINT,
    ADD COLUMN prior_value         BIGINT;
ALTER TABLE cost_settlement DISABLE TRIGGER cost_settlement_append_only;
UPDATE cost_settlement cs
   SET authoritative_value = cs.authoritative_unit_cost * abs(t.qty),
       prior_value         = cs.prior_unit_cost * abs(t.qty)
  FROM trx_line t WHERE t.id = cs.depletion_trx_line_id;
ALTER TABLE cost_settlement ENABLE TRIGGER cost_settlement_append_only;
ALTER TABLE cost_settlement
    ALTER COLUMN authoritative_value SET NOT NULL,
    ALTER COLUMN prior_value         SET NOT NULL;

-- The checkpoint of an average cost pool: its stock at settled_through_*. FIFO
-- and LIFO keep theirs in the pool_state layer rows, and leave these at 0.
ALTER TABLE pool_settlement
    ADD COLUMN settled_qty   BIGINT NOT NULL DEFAULT 0 CHECK (settled_qty >= 0),
    ADD COLUMN settled_value BIGINT NOT NULL DEFAULT 0 CHECK (settled_value >= 0);

-- 0028's body, with the scope taken from recalc_owns.
CREATE OR REPLACE FUNCTION ledger_feed_reseed() RETURNS BIGINT
LANGUAGE plpgsql AS $fn$
DECLARE
    v_count BIGINT;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(32022, 0);

    CREATE TEMP TABLE _reseed_scope ON COMMIT DROP AS
    SELECT p.id AS pool_id,
           t.posted_at AS floor_at,
           t.id        AS floor_id
      FROM pool p
      JOIN LATERAL (
          SELECT tl.posted_at, tl.id
            FROM trx_line tl
           WHERE tl.pool_id = p.id
             AND tl.line_type <> 'cost_adjustment_line'
           ORDER BY tl.posted_at, tl.id
           LIMIT 1
      ) t ON true
     WHERE recalc_owns(p.method);

    INSERT INTO pool_settlement (pool_id, recalc_generation,
                                 recost_floor_posted_at, recost_floor_id)
    SELECT pool_id, 0, floor_at, floor_id FROM _reseed_scope
    ON CONFLICT (pool_id) DO UPDATE
       SET recost_floor_posted_at = LEAST(pool_settlement.recost_floor_posted_at,
                                          EXCLUDED.recost_floor_posted_at),
           recost_floor_id = CASE
               WHEN pool_settlement.recost_floor_posted_at IS NULL
                 OR (EXCLUDED.recost_floor_posted_at, EXCLUDED.recost_floor_id)
                    < (pool_settlement.recost_floor_posted_at,
                       pool_settlement.recost_floor_id)
               THEN EXCLUDED.recost_floor_id
               ELSE pool_settlement.recost_floor_id END;

    INSERT INTO recalc_queue (pool_id)
    SELECT pool_id FROM _reseed_scope
    ON CONFLICT (pool_id) DO NOTHING;

    SELECT count(*) INTO v_count FROM _reseed_scope;
    RETURN v_count;
END
$fn$;

-- The engine consumed earlier marks of average cost pools without costing them.
SELECT ledger_feed_reseed();
