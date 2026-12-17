-- rebuild_scoreboard_v2.sql - build scoreboard v2 (and its shopper state) from
-- the raw events. Used once at the v2 cutover (Drill 2) to give v2 the day's
-- history, and any time v_scoreboard_mismatch_v2 returns rows.
--
-- Safe while the v2 job runs, for the same reason as rebuild_scoreboard.sql:
-- the locks make the job's next scoreboard update wait; rows it inserted but had
-- not committed are not in this rebuild and are added by the job after the
-- locks are released. One transaction: readers never see an empty board.
--
-- Run from the repo root:
--   PowerShell: Get-Content sql\rebuild_scoreboard_v2.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
--   Git Bash:   docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 < sql/rebuild_scoreboard_v2.sql

\set QUIET on
BEGIN;
SET LOCAL lock_timeout = '30s';
-- same order as the job takes them (sessions first, then the board): no deadlock
LOCK TABLE kloudkart.scoreboard_sessions_v2 IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE kloudkart.scoreboard_minute_v2   IN SHARE ROW EXCLUSIVE MODE;

CREATE TEMP TABLE before_totals ON COMMIT DROP AS
SELECT count(*) AS cells, coalesce(sum(views), 0) AS views, coalesce(sum(purchases), 0) AS purchases,
       coalesce(sum(shoppers), 0) AS shoppers, coalesce(sum(buyers), 0) AS buyers
FROM kloudkart.scoreboard_minute_v2;

DELETE FROM kloudkart.scoreboard_sessions_v2;
DELETE FROM kloudkart.scoreboard_minute_v2;

-- must match the v2 aggregation in jobs/common/pg_sink.py (_MERGE_SQL_V2)
INSERT INTO kloudkart.scoreboard_sessions_v2 (window_start, category, session_id, bought)
SELECT date_trunc('minute', event_time), category, session_id, bool_or(event_type = 'purchase')
FROM kloudkart.shopper_events
WHERE session_id IS NOT NULL
GROUP BY 1, 2, 3;

INSERT INTO kloudkart.scoreboard_minute_v2 (window_start, category, views, add_to_carts, purchases,
       purchase_units, purchase_value_ghs, purchases_price_unknown, shoppers, buyers)
SELECT e.window_start, e.category, e.views, e.add_to_carts, e.purchases, e.purchase_units,
       e.purchase_value_ghs, e.purchases_price_unknown,
       coalesce(s.shoppers, 0), coalesce(s.buyers, 0)
FROM (SELECT date_trunc('minute', event_time) AS window_start, category,
             count(*) FILTER (WHERE event_type = 'view')        AS views,
             count(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_carts,
             count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
             coalesce(sum(quantity) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_units,
             coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_value_ghs,
             count(*) FILTER (WHERE event_type = 'purchase' AND unit_price_ghs IS NULL) AS purchases_price_unknown
      FROM kloudkart.shopper_events GROUP BY 1, 2) e
LEFT JOIN (SELECT window_start, category, count(*) AS shoppers, count(*) FILTER (WHERE bought) AS buyers
           FROM kloudkart.scoreboard_sessions_v2 GROUP BY 1, 2) s
       USING (window_start, category);   -- one row per cell on both sides: no fan-out

\set QUIET off
SELECT 'before' AS board, * FROM before_totals
UNION ALL
SELECT 'after', count(*), coalesce(sum(views), 0), coalesce(sum(purchases), 0), coalesce(sum(shoppers), 0), coalesce(sum(buyers), 0) FROM kloudkart.scoreboard_minute_v2;
SELECT count(*) AS mismatched_cells_must_be_0 FROM kloudkart.v_scoreboard_mismatch_v2;
COMMIT;
