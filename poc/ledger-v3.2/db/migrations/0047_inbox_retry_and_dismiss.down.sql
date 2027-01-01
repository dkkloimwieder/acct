DROP FUNCTION ledger_inbox_dismiss(BIGINT, TEXT, TEXT);
DROP FUNCTION ledger_inbox_retry(BIGINT);

-- The older schema has no dismissed entries. The reason goes into the error.
UPDATE ledger_inbox
   SET status = 'failed', error = format('dismissed by %s: %s', dismissed_by, dismiss_reason),
       dismissed_by = NULL, dismiss_reason = NULL
 WHERE status = 'dismissed';

ALTER TABLE ledger_inbox
    DROP CONSTRAINT ledger_inbox_dismissal,
    DROP COLUMN dismiss_reason,
    DROP COLUMN dismissed_by,
    DROP CONSTRAINT ledger_inbox_status_check,
    ADD CONSTRAINT ledger_inbox_status_check CHECK (status IN ('pending', 'done', 'failed'));
