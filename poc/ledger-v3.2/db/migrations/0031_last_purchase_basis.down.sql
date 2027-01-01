-- Postgres cannot remove an enum label. The label stays, and the up migration
-- applies again over it.
SELECT 1;
