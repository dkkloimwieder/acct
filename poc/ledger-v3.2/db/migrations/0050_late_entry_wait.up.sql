-- Late entries wait, and one pass handles them together (acct-m0ab.1,
-- design-v3.2 §5.3a).
--
-- A late entry has a date before entries of its pool that already have a final
-- cost. Each pass for a late entry reads the stream of the pool again and can
-- write a correction for every later depletion. So the pool waits after its first
-- late entry, and one pass handles everything that came until then.

CREATE TABLE recalc_config (
    id              BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    -- 0 = no wait. 'infinity' = only a close or ledger_settle_pool() makes the
    -- costs final.
    late_entry_wait INTERVAL NOT NULL DEFAULT '1 hour'
                    CHECK (late_entry_wait >= INTERVAL '0')
);
INSERT INTO recalc_config DEFAULT VALUES;

-- Without the row no pool would wait.
CREATE FUNCTION recalc_config_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'recalc_config must keep its single row (UPDATE it instead)';
END;
$$;

CREATE TRIGGER recalc_config_keep
    BEFORE DELETE OR TRUNCATE ON recalc_config
    FOR EACH STATEMENT EXECUTE FUNCTION recalc_config_guard();

-- When the first late entry since the last pass arrived. A floor without this time
-- does not wait: a corrected transfer, a new average range, a reseed.
ALTER TABLE pool_settlement
    ADD COLUMN recost_wait_from TIMESTAMPTZ,
    ADD CONSTRAINT pool_settlement_wait_needs_floor
        CHECK (recost_wait_from IS NULL OR recost_floor_posted_at IS NOT NULL);

-- The pools that wait, and until when. `ledger_recalc_step()` does not claim them.
-- A wait ends early in two cases:
-- - The unsettled entries reach half of the bound at which the ledger refuses new
--   entries (0018). So a wait alone never causes that refusal.
-- - A period is pending close, because its close needs every pool.
CREATE VIEW recalc_waiting AS
SELECT ps.pool_id,
       ps.recost_wait_from + c.late_entry_wait AS due_at
  FROM pool_settlement ps
 CROSS JOIN recalc_config c
 CROSS JOIN recalc_backpressure_config b
  LEFT JOIN recalc_backlog l ON l.pool_id = ps.pool_id
 WHERE ps.recost_wait_from + c.late_entry_wait > now()
   AND COALESCE(l.pending_events, 0) * 2 < b.bound_events
   AND NOT EXISTS (SELECT 1 FROM accounting_period WHERE state = 'closing');

-- 0028's gauge. The age of the oldest mark shows an engine that is behind, so it
-- leaves out the pools that wait.
CREATE OR REPLACE VIEW recalc_queue_depth AS
SELECT count(*)                                           AS dirty_pools,
       min(q.enqueued_at) FILTER (WHERE w.pool_id IS NULL) AS oldest_enqueued_at,
       (SELECT count(*) FROM recalc_escalation WHERE resolved_at IS NULL)
                                                          AS halted_pools,
       count(w.pool_id)                                   AS waiting_pools
  FROM recalc_queue q
  LEFT JOIN recalc_waiting w ON w.pool_id = q.pool_id;
