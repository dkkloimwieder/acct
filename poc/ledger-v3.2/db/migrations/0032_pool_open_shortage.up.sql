-- The open shortage of a FIFO/LIFO pool at settled_through_* (design-v3.2
-- §5.1): quantity issued that no receipt supplied yet, and its temporary value
-- at the observed cost of those issues. Written by the recalc engine.
--
-- The checkpoint layers cannot express a shortage, so a pass over a short pool
-- replays from opening. The close sweep subtracts short_value from the layer
-- value.
ALTER TABLE pool_settlement
    ADD COLUMN short_qty   BIGINT NOT NULL DEFAULT 0 CHECK (short_qty >= 0),
    ADD COLUMN short_value BIGINT NOT NULL DEFAULT 0 CHECK (short_value >= 0);
