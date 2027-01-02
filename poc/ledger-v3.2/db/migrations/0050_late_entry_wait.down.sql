DROP VIEW recalc_queue_depth;
CREATE VIEW recalc_queue_depth AS
SELECT count(*)         AS dirty_pools,
       min(enqueued_at) AS oldest_enqueued_at,
       (SELECT count(*) FROM recalc_escalation WHERE resolved_at IS NULL)
                        AS halted_pools
FROM recalc_queue;
DROP VIEW recalc_waiting;
ALTER TABLE pool_settlement DROP COLUMN recost_wait_from;
DROP TABLE recalc_config;
DROP FUNCTION recalc_config_guard();
