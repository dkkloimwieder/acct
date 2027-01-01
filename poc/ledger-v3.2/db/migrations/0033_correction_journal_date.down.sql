COMMENT ON COLUMN posting_line.posted_at IS NULL;
DROP TRIGGER posting_line_correction_guard ON posting_line;
DROP FUNCTION period_guard_correction();
