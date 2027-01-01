-- An entry for a specific unit can wait in the queue (acct-zrju.3, design-v3.2
-- §3.1).
--
-- A specific unit has no cost before its own receipt. So an entry that takes the
-- unit out cannot post first, and a receipt cannot post while the unit is still in
-- stock. In the queue, such an entry stays 'pending', `error` holds the reason,
-- and the drain claims it again after `retry_at`.

ALTER TABLE ledger_inbox
    ADD COLUMN retry_at TIMESTAMPTZ,
    ADD CONSTRAINT ledger_inbox_retry_is_pending CHECK (retry_at IS NULL OR status = 'pending');
