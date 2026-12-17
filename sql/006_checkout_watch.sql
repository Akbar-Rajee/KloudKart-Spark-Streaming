-- 006_checkout_watch.sql: the checkout-drop watch (Stage 9 improvement).
--
-- Nana's example: during a phone-accessories flash sale shoppers added to cart
-- but did not pay, and nobody saw it until the next morning. This compares each
-- category's cart-to-purchase rate over the last few minutes with the same
-- category's own rate over the two hours before, and says "CHECKOUT DROP" only
-- when the fall is both large and too big to be chance at the traffic seen.
--
-- Two tests, both must hold (one alone is not enough):
--   large:    recent rate below drop_ratio x the normal rate (default 0.6)
--   not luck: z <= z_limit (default -3), where z = (purchases - expected) / sd
--             and purchases ~ Binomial(carts, normal rate). At normal rate and
--             -3, chance alone gets past this about 1 time in 740 per category.
-- Low traffic gives "too little traffic to judge", never an alert.
--
-- Reads v_scoreboard_minute, so it follows whichever scoreboard is live.
-- Only whole minutes count (the current minute is still filling).
-- Idempotent: CREATE OR REPLACE.
--   Get-Content sql\006_checkout_watch.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1

BEGIN;

CREATE OR REPLACE FUNCTION kloudkart.checkout_watch(
    as_of              timestamptz DEFAULT now(),
    recent_min         int         DEFAULT 15,    -- the window being judged
    baseline_min       int         DEFAULT 120,   -- "normal" = the two hours before it
    min_carts          int         DEFAULT 30,    -- fewer recent carts: too little to judge
    min_baseline_carts int         DEFAULT 100,   -- fewer baseline carts: no reliable "normal"
    z_limit            numeric     DEFAULT -3,
    drop_ratio         numeric     DEFAULT 0.6)
RETURNS TABLE (category text, recent_carts bigint, recent_purchases bigint,
               recent_pct numeric, normal_pct numeric, expected_purchases numeric,
               z numeric, verdict text)
LANGUAGE sql STABLE AS $$
    WITH bounds AS (
        SELECT date_trunc('minute', as_of)                                    AS recent_end,
               date_trunc('minute', as_of) - make_interval(mins => recent_min) AS recent_start,
               date_trunc('minute', as_of) - make_interval(mins => recent_min + baseline_min) AS base_start),
    agg AS (
        SELECT s.category,
               coalesce(sum(s.add_to_carts) FILTER (WHERE s.window_start >= b.recent_start), 0) AS rc,
               coalesce(sum(s.purchases)    FILTER (WHERE s.window_start >= b.recent_start), 0) AS rp,
               coalesce(sum(s.add_to_carts) FILTER (WHERE s.window_start <  b.recent_start), 0) AS bc,
               coalesce(sum(s.purchases)    FILTER (WHERE s.window_start <  b.recent_start), 0) AS bp
        FROM kloudkart.v_scoreboard_minute s CROSS JOIN bounds b
        WHERE s.window_start >= b.base_start AND s.window_start < b.recent_end
        GROUP BY s.category),
    rated AS (
        SELECT a.*,
               CASE WHEN bc > 0 THEN bp::numeric / bc END AS r0,
               CASE WHEN rc > 0 THEN rp::numeric / rc END AS r1
        FROM agg a)
    SELECT category, rc, rp,
           round(100 * r1, 1), round(100 * r0, 1), round(rc * r0, 1),
           CASE WHEN r0 > 0 AND r0 < 1 AND rc > 0
                THEN round((rp - rc * r0) / sqrt(rc * r0 * (1 - r0)), 2) END,
           CASE WHEN rc < min_carts OR bc < min_baseline_carts OR r0 IS NULL OR r0 <= 0 OR r0 >= 1
                     THEN 'too little traffic to judge'
                WHEN (rp - rc * r0) / sqrt(rc * r0 * (1 - r0)) <= z_limit
                     AND r1 < drop_ratio * r0
                     THEN 'CHECKOUT DROP'
                ELSE 'normal' END
    FROM rated
    ORDER BY category
$$;

COMMENT ON FUNCTION kloudkart.checkout_watch IS
  'Per category: is the cart-to-purchase rate over the last recent_min whole minutes far below '
  'its own rate over the baseline_min before? See sql/006_checkout_watch.sql.';

-- What the analyst queries: the watch as of now, with the default settings.
CREATE OR REPLACE VIEW kloudkart.v_checkout_watch AS
SELECT * FROM kloudkart.checkout_watch();

COMMIT;
