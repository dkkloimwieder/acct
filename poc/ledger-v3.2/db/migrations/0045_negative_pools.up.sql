-- The pools with negative stock (acct-zrju.3, design-v3.2 §9 Q3b).
--
-- The ledger accepts an entry without enough stock, for every method except
-- specific. This view shows the shortages that exist now. The close of a period
-- refuses a pool that is negative at the end of that period.

CREATE VIEW negative_pools AS
SELECT p.id AS pool_id, p.sku_id, p.location_id, p.method, s.qty, s.value_sum
  FROM pool_state s JOIN pool p ON p.id = s.pool_id
 WHERE s.layer_id = 0 AND s.qty < 0;
