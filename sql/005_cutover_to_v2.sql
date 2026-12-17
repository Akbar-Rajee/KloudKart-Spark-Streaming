-- 005_cutover_to_v2.sql - point the analyst views at scoreboard v2.
-- Run only after the v2 job is running and rebuild_scoreboard_v2.sql reported
-- mismatched_cells_must_be_0 = 0 (runbook section 6). One transaction: the
-- analyst sees v1 numbers or v2 numbers, never a mix.
-- Existing columns keep their names and order; the new ones are appended, so
-- saved analyst queries keep working.
-- Rollback: re-run 003_views.sql (points the views back at v1's table).
SET search_path = kloudkart, public;
BEGIN;

CREATE OR REPLACE VIEW v_scoreboard_minute AS
SELECT window_start, category, views, add_to_carts, purchases, purchase_units,
       purchase_value_ghs, purchases_price_unknown, view_to_cart_pct, cart_to_purchase_pct,
       is_settled, updated_at, shoppers, buyers, shopper_conversion_pct
FROM v_scoreboard_minute_v2;

CREATE OR REPLACE VIEW v_scoreboard_today AS
SELECT category,
       sum(views)              AS views,
       sum(add_to_carts)       AS add_to_carts,
       sum(purchases)          AS purchases,
       sum(purchase_value_ghs) AS purchase_value_ghs,
       sum(purchases_price_unknown) AS purchases_price_unknown,
       round(100.0 * sum(purchases) / NULLIF(sum(add_to_carts), 0), 1) AS cart_to_purchase_pct,
       max(updated_at)         AS last_updated
       -- shoppers are not summed across minutes: one shopper active in several
       -- minutes would count several times. Per-day uniques: query the raw table.
FROM scoreboard_minute_v2
WHERE window_start >= date_trunc('day', now())
GROUP BY category;

COMMIT;
