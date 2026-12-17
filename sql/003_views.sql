-- 003_views.sql — what Nana's analyst queries, and what the freshness alert reads.
-- Idempotent (CREATE OR REPLACE).
SET search_path = kloudkart, public;

-- Live scoreboard: per category, per minute, with the funnel ratios Nana cares
-- about (cart adds that never become purchases = the discount isn't working).
-- One transaction: re-running this file is also the rollback from scoreboard v2
-- (005_cutover_to_v2.sql adds columns to this view; a view cannot lose columns
-- in place, so it is dropped and recreated; readers never see it missing).
BEGIN;
DROP VIEW IF EXISTS v_scoreboard_minute;
CREATE VIEW v_scoreboard_minute AS
SELECT window_start,
       category,
       views,
       add_to_carts,
       purchases,
       purchase_units,
       purchase_value_ghs,
       purchases_price_unknown,
       round(100.0 * add_to_carts / NULLIF(views, 0), 1)      AS view_to_cart_pct,
       round(100.0 * purchases    / NULLIF(add_to_carts, 0), 1) AS cart_to_purchase_pct,
       -- a minute is settled 30 min after it ends (ADR-003); later events are
       -- still counted, and logged in scoreboard_late_arrivals
       (window_start + interval '31 minutes' < now())          AS is_settled,
       updated_at
FROM scoreboard_minute;

-- Today so far (UTC = Ghana time), per category.
CREATE OR REPLACE VIEW v_scoreboard_today AS
SELECT category,
       sum(views)              AS views,
       sum(add_to_carts)       AS add_to_carts,
       sum(purchases)          AS purchases,
       sum(purchase_value_ghs) AS purchase_value_ghs,
       sum(purchases_price_unknown) AS purchases_price_unknown,
       round(100.0 * sum(purchases) / NULLIF(sum(add_to_carts), 0), 1) AS cart_to_purchase_pct,
       max(updated_at)         AS last_updated
FROM scoreboard_minute
WHERE window_start >= date_trunc('day', now())
GROUP BY category;

-- Freshness per batch: landed -> queryable, in seconds.
--   worst_file_latency_s: the oldest file in the batch, from landing to commit
--   processing_s:         time spent inside foreachBatch (Spark + DB)
CREATE OR REPLACE VIEW v_batch_latency AS
SELECT query_name, batch_id, started_at, committed_at, files, data_lines,
       inserted, duplicates, quarantined, late_beyond_threshold,
       round(extract(epoch FROM committed_at - min_landed_at)::numeric, 2) AS worst_file_latency_s,
       round(extract(epoch FROM committed_at - max_landed_at)::numeric, 2) AS best_file_latency_s,
       round(extract(epoch FROM committed_at - started_at)::numeric, 2)    AS processing_s
FROM batch_log;

-- Per file: landed -> queryable (a file is queryable when its batch commits).
CREATE OR REPLACE VIEW v_file_latency AS
SELECT m.source_file, m.landed_at, b.committed_at, m.data_lines, m.query_name, m.batch_id,
       round(extract(epoch FROM b.committed_at - m.landed_at)::numeric, 2) AS landed_to_queryable_s
FROM file_manifest m
JOIN batch_log b USING (query_name, batch_id);

-- Consistency check: scoreboard must equal a GROUP BY over the raw events.
-- Zero rows = consistent. Used by the reconciler and after every drill.
CREATE OR REPLACE VIEW v_scoreboard_mismatch AS
WITH raw AS (
    SELECT date_trunc('minute', event_time) AS window_start, category,
           count(*) FILTER (WHERE event_type = 'view')        AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_carts,
           count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
           coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_value_ghs
    FROM shopper_events
    GROUP BY 1, 2
)
SELECT coalesce(r.window_start, s.window_start) AS window_start,
       coalesce(r.category, s.category)         AS category,
       r.views AS raw_views, s.views AS sb_views,
       r.add_to_carts AS raw_carts, s.add_to_carts AS sb_carts,
       r.purchases AS raw_purchases, s.purchases AS sb_purchases,
       r.purchase_value_ghs AS raw_value, s.purchase_value_ghs AS sb_value
FROM raw r
FULL JOIN scoreboard_minute s USING (window_start, category)
WHERE r.views        IS DISTINCT FROM s.views
   OR r.add_to_carts IS DISTINCT FROM s.add_to_carts
   OR r.purchases    IS DISTINCT FROM s.purchases
   OR r.purchase_value_ghs IS DISTINCT FROM s.purchase_value_ghs;

COMMIT;
