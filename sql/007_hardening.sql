-- 007_hardening.sql: robustness review of 2026-12-18 (docs/operations/runbook.md section 7).
-- Idempotent: safe to run again. Applied to the live database with
--   Get-Content sql\007_hardening.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
-- Adds no data and removes none.

SET search_path = kloudkart, public;

-- 1. Two new quarantine reasons (jobs/common/rules.py). Before them, such a line
--    passed the parser but the database refused it, so its batch failed on every
--    restart and every later file waited behind it:
--      contains_nul          a NUL character, which PostgreSQL text cannot hold
--                            (the stored raw_line has it replaced; line_hash is of the original)
--      implausible_quantity  quantity above 10,000 (real maximum: 5), which could also
--                            overflow the scoreboard's purchase value
--    The constraint is replaced inside one transaction; every existing row already
--    satisfies the new, wider list.
BEGIN;
ALTER TABLE quarantine_events DROP CONSTRAINT IF EXISTS quarantine_events_reason_check;
ALTER TABLE quarantine_events ADD CONSTRAINT quarantine_events_reason_check CHECK (reason IN
    ('truncated_row','invalid_event_id','invalid_event_time',
     'implausible_event_time','unknown_event_type','invalid_quantity',
     'unknown_category','contains_nul','implausible_quantity'));
COMMIT;

-- 2. BRIN indexes on append-ordered times: a few pages each, and since PostgreSQL 16
--    they do not stop HOT updates (batch_log.committed_at is set by an UPDATE in the
--    same transaction that inserts the row).
--    file_manifest(landed_at): reconcile --day picks a day's files by landing time.
--    batch_log(committed_at):  the freshness monitor reads recent batches every 10 s;
--                              ~17,000 rows a day when the feed never pauses.
CREATE INDEX IF NOT EXISTS file_manifest_landed_brin ON file_manifest USING brin (landed_at);
CREATE INDEX IF NOT EXISTS batch_log_committed_brin  ON batch_log     USING brin (committed_at);
