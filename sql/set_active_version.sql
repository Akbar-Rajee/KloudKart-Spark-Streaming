-- set_active_version.sql - declare which query version may write (runbook section 6).
-- Run only while NO streaming job is running (ops status: NOT RUNNING).
--   PowerShell: Get-Content sql\set_active_version.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -v q=shopper_events_v2 -v sb=v2 -v note="'Drill 2 cutover'"
-- Rollback to v1: the same with -v q=shopper_events_v1 -v sb=v1
UPDATE kloudkart.active_version
SET query_name = :'q', scoreboard_version = :'sb', set_at = now(), note = :note
RETURNING query_name, scoreboard_version, set_at, note;
