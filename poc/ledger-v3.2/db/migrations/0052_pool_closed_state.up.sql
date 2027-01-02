-- The stock of a pool at the end of the closed periods (acct-m0ab.3, design-v3.2
-- §5.1f).
--
-- A late entry makes the engine read the stream of its pool again. No entry can
-- change a closed period, so the pass can start at the closed frontier. The first
-- such pass after a close saves the stock there, and the later ones start with it.
--
-- This is a cache. Without the row a pass starts at the first entry and gets the
-- same costs. ledger_reopen_period() deletes the rows that are after the new
-- frontier. A pass with a recost floor before closed_before does not use the row, so
-- a reseed still compares every closed cost.
CREATE TABLE pool_closed_state (
    pool_id       BIGINT PRIMARY KEY REFERENCES pool (id),
    -- The stock before every entry with this or a later date.
    closed_before TIMESTAMPTZ NOT NULL,
    -- The open layers, oldest first. The stock of an average cost pool is one
    -- element with the id 0. The pool has no shortage here.
    layer_ids     BIGINT[] NOT NULL,
    qtys          BIGINT[] NOT NULL,
    layer_values  BIGINT[] NOT NULL,
    CONSTRAINT pool_closed_state_same_length
        CHECK (cardinality(layer_ids) = cardinality(qtys)
           AND cardinality(layer_ids) = cardinality(layer_values)),
    CONSTRAINT pool_closed_state_not_negative
        CHECK (0 <= ALL (qtys) AND 0 <= ALL (layer_values))
);
