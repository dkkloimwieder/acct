-- What a person can do with an entry that the ledger could not post (acct-1vur.18,
-- design-v3.2 §3.1).
--
-- Such an entry stops the close of its period (0046). A person corrects the cause
-- and tries the entry again, or dismisses it. A dismissed entry is never posted,
-- and it keeps the name and the reason.

ALTER TABLE ledger_inbox
    DROP CONSTRAINT ledger_inbox_status_check,
    ADD CONSTRAINT ledger_inbox_status_check
        CHECK (status IN ('pending', 'done', 'failed', 'dismissed')),
    ADD COLUMN dismissed_by TEXT,
    ADD COLUMN dismiss_reason TEXT,
    ADD CONSTRAINT ledger_inbox_dismissal CHECK (
        CASE WHEN status = 'dismissed'
             THEN COALESCE(btrim(dismissed_by), '') <> '' AND COALESCE(btrim(dismiss_reason), '') <> ''
             ELSE dismissed_by IS NULL AND dismiss_reason IS NULL END);

-- Put a failed entry back in the queue.
CREATE FUNCTION ledger_inbox_retry(p_id BIGINT) RETURNS void
LANGUAGE plpgsql AS $fn$
BEGIN
    UPDATE ledger_inbox SET status = 'pending', error = NULL, drained_at = NULL
     WHERE id = p_id AND status = 'failed';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'InboxEntry: ledger_inbox row % is not a failed entry', p_id
            USING ERRCODE = '55000';
    END IF;
END
$fn$;

-- Give up an entry that is not posted.
CREATE FUNCTION ledger_inbox_dismiss(p_id BIGINT, p_actor TEXT, p_reason TEXT) RETURNS void
LANGUAGE plpgsql AS $fn$
BEGIN
    UPDATE ledger_inbox
       SET status = 'dismissed', dismissed_by = p_actor, dismiss_reason = p_reason,
           retry_at = NULL, drained_at = clock_timestamp()
     WHERE id = p_id AND status IN ('pending', 'failed');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'InboxEntry: ledger_inbox row % is not an entry that waits or failed', p_id
            USING ERRCODE = '55000';
    END IF;
END
$fn$;
