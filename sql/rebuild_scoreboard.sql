-- rebuild_scoreboard.sql - recompute the live scoreboard from the raw events.
--
-- The raw table (shopper_events) is the source of truth; the scoreboard is a
-- summary of it. Use this when the scoreboard is wrong (v_scoreboard_mismatch
-- returns rows), after a rollback between query versions, or to fill a new
-- scoreboard (Drill 2). See docs/operations/runbook.md.
--
-- Safe while the streaming job runs: the lock makes the job's next scoreboard
-- update wait (a few seconds); rows it inserted but had not committed yet are
-- not in this rebuild and are added by the job's own update after the lock is
-- released, so nothing is counted twice or missed. One transaction: readers
-- see the old board or the new one, never an empty one.
--
-- Run from the repo root:
--   PowerShell: Get-Content sql\rebuild_scoreboard.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
--   Git Bash:   docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 < sql/rebuild_scoreboard.sql

\set QUIET on
BEGIN;
SET LOCAL lock_timeout = '30s';
LOCK TABLE kloudkart.scoreboard_minute IN SHARE ROW EXCLUSIVE MODE;

CREATE TEMP TABLE before_totals ON COMMIT DROP AS
SELECT count(*) AS cells, coalesce(sum(views), 0) AS views, coalesce(sum(purchases), 0) AS purchases,
       coalesce(sum(purchase_value_ghs), 0) AS value_ghs
FROM kloudkart.scoreboard_minute;

DELETE FROM kloudkart.scoreboard_minute;

-- must match the aggregation in jobs/common/pg_sink.py (_MERGE_SQL, "agg")
INSERT INTO kloudkart.scoreboard_minute (window_start, category, views, add_to_carts, purchases,
                                         purchase_units, purchase_value_ghs, purchases_price_unknown)
SELECT date_trunc('minute', event_time), category,
       count(*) FILTER (WHERE event_type = 'view'),
       count(*) FILTER (WHERE event_type = 'add_to_cart'),
       count(*) FILTER (WHERE event_type = 'purchase'),
       coalesce(sum(quantity) FILTER (WHERE event_type = 'purchase'), 0),
       coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0),
       count(*) FILTER (WHERE event_type = 'purchase' AND unit_price_ghs IS NULL)
FROM kloudkart.shopper_events
GROUP BY 1, 2;

\set QUIET off
SELECT 'before' AS board, * FROM before_totals
UNION ALL
SELECT 'after', count(*), coalesce(sum(views), 0), coalesce(sum(purchases), 0), coalesce(sum(purchase_value_ghs), 0) FROM kloudkart.scoreboard_minute;
SELECT count(*) AS mismatched_cells_must_be_0 FROM kloudkart.v_scoreboard_mismatch;
COMMIT;
