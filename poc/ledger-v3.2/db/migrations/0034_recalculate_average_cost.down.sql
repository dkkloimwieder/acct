-- Restore 0028's scope.
CREATE OR REPLACE FUNCTION ledger_feed_reseed() RETURNS BIGINT
LANGUAGE plpgsql AS $fn$
DECLARE
    v_count BIGINT;
BEGIN
    -- Converge with the closer on the sentinel the admission guard uses
    -- (0022), so the pool set and the closed-period picture cannot shift
    -- underneath this routine while a close is stamping.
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
     WHERE p.method IN ('fifo', 'lifo');

    -- Floors first. The (posted_at, id) pair is a REAL position in the R-1
    -- ordering — the pool's earliest physical event — because both guarded-min
    -- sites compare the pair lexicographically; a floor_at from one row and a
    -- floor_id from another would not order against anything.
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

    -- Then marks.
    INSERT INTO recalc_queue (pool_id)
    SELECT pool_id FROM _reseed_scope
    ON CONFLICT (pool_id) DO NOTHING;

    SELECT count(*) INTO v_count FROM _reseed_scope;
    RETURN v_count;
END
$fn$;

ALTER TABLE pool_settlement DROP COLUMN settled_value, DROP COLUMN settled_qty;
ALTER TABLE cost_settlement DROP COLUMN prior_value, DROP COLUMN authoritative_value;
DROP FUNCTION recalc_owns(pool_method);
