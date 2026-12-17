-- 001_schema.sql — every table the streaming job writes, plus the analyst views.
--
-- Safe to run repeatedly (IF NOT EXISTS / OR REPLACE): applying it twice is a
-- no-op, so the runbook can always say "apply the schema" without thinking.
--
-- Apply (PowerShell, from the repo root):
--   Get-Content sql/001_schema.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
-- (the db container authenticates the local psql session; no password is typed)
--
-- Time: every timestamp is timestamptz and the feed is UTC. Ghana is UTC+0 all
-- year with no daylight saving, so a UTC calendar day IS Kloud Kart's business day.

CREATE SCHEMA IF NOT EXISTS kloudkart;
SET search_path = kloudkart, public;

-- ---------------------------------------------------------------- reference
-- Product catalogue. The category on an event is sometimes WRONG (diagnosis,
-- finding F5); the catalogue decides which category an event is counted under.
-- Seeded from the diagnosed feed (sql/002_seed_catalogue.sql) because no product
-- master was supplied; in production this is a feed from the product system.
CREATE TABLE IF NOT EXISTS ref_product (
    product_id      integer PRIMARY KEY,
    category        text        NOT NULL,
    list_price_ghs  numeric(14,2),
    source          text        NOT NULL DEFAULT 'derived_from_feed',
    loaded_at       timestamptz NOT NULL DEFAULT now()
);

-- -------------------------------------------------------------- raw events
-- One row per real shopper event. event_id is the business key: a re-sent row,
-- a re-uploaded file, or a re-run Spark batch can never create a second row.
CREATE TABLE IF NOT EXISTS shopper_events (
    event_id                text        PRIMARY KEY,
    event_time              timestamptz NOT NULL,
    event_type              text        NOT NULL CHECK (event_type IN ('view','add_to_cart','purchase')),
    category                text        NOT NULL CHECK (category IN
                               ('Phones and Accessories','Appliances','Fashion','Groceries')),
    category_source         text        NOT NULL CHECK (category_source IN ('catalogue','label')),
    category_label_mismatch boolean     NOT NULL DEFAULT false,
    session_id              text,
    customer_id             text,                  -- NULL = guest shopper (valid)
    product_id              integer,               -- NULL = id missing on the feed
    quantity                integer     NOT NULL CHECK (quantity > 0),
    unit_price_ghs          numeric(14,2),         -- NULL = price unknown, see price_status
    price_status            text        NOT NULL,
    device                  text,
    city                    text,
    event_type_raw          text,
    category_raw            text,
    -- lineage: where this row came from and when it became queryable
    source_file             text        NOT NULL,
    line_no                 integer     NOT NULL,
    landed_at               timestamptz NOT NULL,  -- file modification time
    ingested_at             timestamptz NOT NULL DEFAULT clock_timestamp(),
    query_name              text        NOT NULL,
    batch_id                bigint      NOT NULL
);
-- Deliberately NOT partitioned by day: a partitioned table's primary key must
-- include the partition column, so event_id would only be unique per day, and
-- the feed re-sends events with a DIFFERENT event_time (diagnosis F2). The
-- duplicate guarantee is worth more than easier retention at this volume.
-- One index only: every index is paid for on every insert. Daily reconciliation
-- and freshness queries filter on event_time / ingested_at; the scoreboard
-- serves the live aggregates, so no (type, time) index is needed.
CREATE INDEX IF NOT EXISTS shopper_events_time_idx ON shopper_events (event_time);
CREATE INDEX IF NOT EXISTS shopper_events_ingested_brin ON shopper_events USING brin (ingested_at);

-- ---------------------------------------------------------------- quarantine
-- Rows we could not trust as events: kept verbatim with a reason, never dropped.
-- line_hash makes a re-uploaded bad line land once, not once per upload.
CREATE TABLE IF NOT EXISTS quarantine_events (
    line_hash    text        PRIMARY KEY,           -- sha256 of the raw line
    reason       text        NOT NULL CHECK (reason IN
                    ('truncated_row','invalid_event_id','invalid_event_time',
                     'implausible_event_time','unknown_event_type','invalid_quantity',
                     'unknown_category')),
    raw_line     text        NOT NULL,
    source_file  text        NOT NULL,
    line_no      integer     NOT NULL,
    landed_at    timestamptz NOT NULL,
    ingested_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    query_name   text        NOT NULL,
    batch_id     bigint      NOT NULL
);

-- ------------------------------------------------------------- batch sentinel
-- One row per Spark micro-batch that COMMITTED. Inserted in the same transaction
-- as the data: if the row exists, the batch's effects exist, exactly once.
CREATE TABLE IF NOT EXISTS batch_log (
    query_name        text        NOT NULL,
    batch_id          bigint      NOT NULL,
    started_at        timestamptz NOT NULL,
    committed_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    files             integer     NOT NULL,
    data_lines        integer     NOT NULL,
    header_lines      integer     NOT NULL,
    valid_rows        integer     NOT NULL,
    inserted          integer     NOT NULL,         -- genuinely new events
    duplicates        integer     NOT NULL,         -- valid rows whose event_id already existed
    quarantined       integer     NOT NULL,
    late_beyond_threshold integer NOT NULL DEFAULT 0,  -- new events > 30 min late
    min_landed_at     timestamptz,
    max_landed_at     timestamptz,
    PRIMARY KEY (query_name, batch_id)
);

-- forward-compatible upgrade for databases created before this column existed
ALTER TABLE batch_log ADD COLUMN IF NOT EXISTS late_beyond_threshold integer NOT NULL DEFAULT 0;

-- --------------------------------------------------------------- file manifest
-- Every file the job read, with the line count it saw. The reconciler compares
-- this with the file on disk: a mismatch means a half-written file was read.
CREATE TABLE IF NOT EXISTS file_manifest (
    source_file   text        PRIMARY KEY,
    landed_at     timestamptz NOT NULL,
    has_header    boolean     NOT NULL,
    data_lines    integer     NOT NULL,
    query_name    text        NOT NULL,
    batch_id      bigint      NOT NULL,
    ingested_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- ----------------------------------------------------------------- scoreboard
-- Per minute (event time) x category. Incremented ONLY from rows that were newly
-- inserted into shopper_events in the same transaction, so it can never count an
-- event twice, and it always equals a GROUP BY over shopper_events.
CREATE TABLE IF NOT EXISTS scoreboard_minute (
    window_start        timestamptz NOT NULL,
    category            text        NOT NULL,
    views               bigint      NOT NULL DEFAULT 0,
    add_to_carts        bigint      NOT NULL DEFAULT 0,
    purchases           bigint      NOT NULL DEFAULT 0,
    purchase_units      bigint      NOT NULL DEFAULT 0,
    purchase_value_ghs  numeric(16,2) NOT NULL DEFAULT 0,  -- known prices only
    purchases_price_unknown bigint  NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_start, category)
) WITH (fillfactor = 70);
-- ----------------------------------------------------------- late arrivals
-- Late-data policy (ADR-003): a scoreboard minute is "settled" 30 minutes after
-- it ends (the feed shows NO event arriving 30 min - 2 h late; 99.6% arrive
-- within 30 min). An event arriving after that is still counted (Finance must
-- match), but the change to a settled minute is recorded here so the analyst
-- can see exactly which past figures moved, when, and by how much.
CREATE TABLE IF NOT EXISTS scoreboard_late_arrivals (
    query_name    text        NOT NULL,
    batch_id      bigint      NOT NULL,
    window_start  timestamptz NOT NULL,
    category      text        NOT NULL,
    events        integer     NOT NULL,
    purchases     integer     NOT NULL,
    recorded_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (query_name, batch_id, window_start, category)
);

-- fillfactor 70: the same few rows are updated every batch. Free space on each
-- page lets PostgreSQL do HOT (heap-only tuple) updates that skip index writes,
-- so the table does not bloat during a two-hour flash sale.
ALTER TABLE scoreboard_minute SET (autovacuum_vacuum_scale_factor = 0.05);
