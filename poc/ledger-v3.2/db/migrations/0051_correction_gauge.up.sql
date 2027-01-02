-- How many corrections the engine posts for the entries of a pool (acct-m0ab.1,
-- design-v3.2 §5.3a).
--
-- The last 24 hours, for each pool with a correction. The first final cost of a
-- depletion can need one correction, because the hot path posts an estimate. So a
-- number of corrections far above the number of entries shows that late entries
-- correct the same depletions again and again. `entries` counts by business date,
-- so it leaves out an entry with an older date.
CREATE VIEW recalc_corrections AS
SELECT p.id AS pool_id, t.entries, t.corrections
  FROM pool p
 CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE l.line_type <> 'cost_adjustment_line') AS entries,
           count(*) FILTER (WHERE l.line_type = 'cost_adjustment_line')  AS corrections
      FROM trx_line l
     WHERE l.pool_id = p.id
       AND l.posted_at > now() - INTERVAL '24 hours'
       AND l.posted_at <= now()) t
 WHERE t.corrections > 0;
