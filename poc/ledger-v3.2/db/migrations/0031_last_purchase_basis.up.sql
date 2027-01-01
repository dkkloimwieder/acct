-- A third observed-cost basis for FIFO/LIFO depletions (design-v3.2 §3): the
-- unit cost of the pool's latest purchase receipt. The observed cost is
-- temporary. Recalc replaces it with the cost of the receipts that supplied
-- the quantity.
ALTER TYPE pool_provisional_basis ADD VALUE IF NOT EXISTS 'last_purchase';
