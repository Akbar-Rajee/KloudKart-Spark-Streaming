-- 004_scoreboard_v2.sql - scoreboard v2: adds unique shoppers and unique buyers
-- per category per minute (Drill 2, runbook section 6).
--
-- Why this is a new version and not an edit of v1: a count of *different*
-- shoppers cannot be added up batch by batch the way views can. The same
-- shopper seen in two batches must count once, so v2 keeps state the job did
-- not have before (which sessions it has already counted, per minute and
-- category), and that state must be built from the raw history before the job
-- adds to it. v1's table and checkpoint stay untouched: they are the rollback.
--
-- Idempotent (IF NOT EXISTS / CREATE OR REPLACE). Creates empty tables and
-- v2-named views only; the analyst views switch in 005_cutover_to_v2.sql.
-- Safe to run while v1 is running.
SET search_path = kloudkart, public;

-- the state: one row per (minute, category, shopper); bought flips false -> true once
CREATE TABLE IF NOT EXISTS scoreboard_sessions_v2 (
    window_start timestamptz NOT NULL,
    category     text        NOT NULL,
    session_id   text        NOT NULL,
    bought       boolean     NOT NULL DEFAULT false,
    PRIMARY KEY (window_start, category, session_id)
);

CREATE TABLE IF NOT EXISTS scoreboard_minute_v2 (
    window_start        timestamptz NOT NULL,
    category            text        NOT NULL,
    views               bigint      NOT NULL DEFAULT 0,
    add_to_carts        bigint      NOT NULL DEFAULT 0,
    purchases           bigint      NOT NULL DEFAULT 0,
    purchase_units      bigint      NOT NULL DEFAULT 0,
    purchase_value_ghs  numeric(16,2) NOT NULL DEFAULT 0,  -- known prices only
    purchases_price_unknown bigint  NOT NULL DEFAULT 0,
    shoppers            bigint      NOT NULL DEFAULT 0,    -- distinct sessions with any event
    buyers              bigint      NOT NULL DEFAULT 0,    -- distinct sessions with a purchase
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_start, category)
) WITH (fillfactor = 70);

CREATE OR REPLACE VIEW v_scoreboard_minute_v2 AS
SELECT window_start, category, views, add_to_carts, purchases, purchase_units,
       purchase_value_ghs, purchases_price_unknown,
       round(100.0 * add_to_carts / NULLIF(views, 0), 1)        AS view_to_cart_pct,
       round(100.0 * purchases    / NULLIF(add_to_carts, 0), 1) AS cart_to_purchase_pct,
       (window_start + interval '31 minutes' < now())           AS is_settled,
       updated_at,
       shoppers,
       buyers,
       round(100.0 * buyers / NULLIF(shoppers, 0), 1)           AS shopper_conversion_pct
FROM scoreboard_minute_v2;

-- Consistency check for v2: every cell equals a GROUP BY over the raw events,
-- including the distinct counts. Zero rows = consistent.
CREATE OR REPLACE VIEW v_scoreboard_mismatch_v2 AS
WITH raw AS (
    SELECT date_trunc('minute', event_time) AS window_start, category,
           count(*) FILTER (WHERE event_type = 'view')        AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_carts,
           count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
           coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_value_ghs,
           count(DISTINCT session_id)                                      AS shoppers,
           count(DISTINCT session_id) FILTER (WHERE event_type = 'purchase') AS buyers
    FROM shopper_events
    GROUP BY 1, 2
)
SELECT coalesce(r.window_start, s.window_start) AS window_start,
       coalesce(r.category, s.category)         AS category,
       r.views AS raw_views, s.views AS sb_views,
       r.purchases AS raw_purchases, s.purchases AS sb_purchases,
       r.shoppers AS raw_shoppers, s.shoppers AS sb_shoppers,
       r.buyers AS raw_buyers, s.buyers AS sb_buyers
FROM raw r
FULL JOIN scoreboard_minute_v2 s USING (window_start, category)
WHERE r.views        IS DISTINCT FROM s.views
   OR r.add_to_carts IS DISTINCT FROM s.add_to_carts
   OR r.purchases    IS DISTINCT FROM s.purchases
   OR r.purchase_value_ghs IS DISTINCT FROM s.purchase_value_ghs
   OR r.shoppers     IS DISTINCT FROM s.shoppers
   OR r.buyers       IS DISTINCT FROM s.buyers;

-- Which query version may write. Exactly one row. The streaming job refuses to
-- start under any other name/scoreboard (jobs/stream_events.py, active_version_guard),
-- so an old version can never be started by mistake next to the new one.
-- Switch it with sql/set_active_version.sql (runbook section 6).
CREATE TABLE IF NOT EXISTS active_version (
    singleton          boolean     PRIMARY KEY DEFAULT true CHECK (singleton),
    query_name         text        NOT NULL,
    scoreboard_version text        NOT NULL CHECK (scoreboard_version IN ('v1', 'v2')),
    set_at             timestamptz NOT NULL DEFAULT now(),
    note               text
);
INSERT INTO active_version (query_name, scoreboard_version, note)
VALUES ('shopper_events_v1', 'v1', 'initial: created by 004_scoreboard_v2.sql')
ON CONFLICT (singleton) DO NOTHING;
