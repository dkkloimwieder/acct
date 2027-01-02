-- The method and the identity of a pool with entries cannot change (acct-zrju.5,
-- design-v3.2 §3.5).
--
-- The hot path and the recalc engine read the method from this row each time. So a
-- change applies to the old entries too: the engine costs them again by other rules,
-- or stops costing them. The item, the location and the identity key select the
-- accounts, the standard cost and the average range of the old entries.

CREATE FUNCTION pool_keeps_method() RETURNS trigger
LANGUAGE plpgsql AS $fn$
BEGIN
    -- A submission inserts its trx row before it reads the method. So this waits
    -- for the submissions under way, and later ones read the changed row.
    LOCK TABLE trx IN SHARE MODE;
    IF EXISTS (SELECT 1 FROM trx_line WHERE pool_id = OLD.id) THEN
        RAISE EXCEPTION 'PoolMethod: pool % has entries, so its method, item, location and identity key cannot change. Create a new item',
            OLD.id USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$fn$;
CREATE TRIGGER pool_keeps_method
    BEFORE UPDATE ON pool
    FOR EACH ROW WHEN ((NEW.method, NEW.sku_id, NEW.location_id, NEW.identity_key)
                       IS DISTINCT FROM (OLD.method, OLD.sku_id, OLD.location_id, OLD.identity_key))
    EXECUTE FUNCTION pool_keeps_method();

-- The search for entries needs a new snapshot after the lock (0030).
CREATE TRIGGER pool_isolation
    BEFORE UPDATE ON pool
    FOR EACH STATEMENT EXECUTE FUNCTION require_read_committed();
