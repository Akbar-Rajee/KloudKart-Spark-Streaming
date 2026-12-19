"""
pg_sink.py - writes one micro-batch to PostgreSQL, exactly once in effect.

Why this is needed: Spark's foreachBatch is AT-LEAST-ONCE. If the job dies after
the database commit but before Spark records the batch as done, Spark replays
the same batch_id on restart. And a re-uploaded file is a NEW file to Spark, so
Spark's checkpoint can't recognise it at all. Correctness therefore lives in the
database, with three guards that solve three different problems:

  1. Batch sentinel   (batch_log PK)        -> a replayed Spark batch is a no-op
  2. Business key     (shopper_events PK)   -> a re-sent/re-uploaded event is stored once
  3. Count only what was newly inserted (INSERT ... RETURNING feeds the
     scoreboard)                            -> the scoreboard can never count twice

All three happen in ONE transaction: claim + raw insert + scoreboard + quarantine
+ manifest + metrics commit together or not at all. A crash at any point leaves
the database either before the batch or after it, never in between.

Efficiency: rows go in with COPY (bulk, one round trip per table) into
session temp tables (created once per connection, emptied at every commit), then
a single set-based INSERT ... SELECT. No per-row INSERTs.

Robustness: every database call is retried on a transient error (restart, network
blip, lock conflict), the connection detects a dead peer in ~25 s (TCP keepalives
and a user timeout), and each batch re-checks that its version is still the active
one (sql/set_active_version.sql then waits for the batch in flight).
"""
import logging
import os
import time
from datetime import timezone

import contextlib

import psycopg

log = logging.getLogger("kloudkart.sink")

EVENT_COLS = ["event_id", "event_time", "event_type", "category", "category_source",
              "category_label_mismatch", "session_id", "customer_id", "product_id",
              "quantity", "unit_price_ghs", "price_status", "device", "city",
              "event_type_raw", "category_raw", "source_file", "line_no", "landed_at"]
QUAR_COLS = ["line_hash", "reason", "raw_line", "source_file", "line_no", "landed_at"]
FILE_COLS = ["source_file", "landed_at", "has_header", "data_lines"]

# Created once per connection; ON COMMIT DELETE ROWS empties them at every commit
# (a rollback discards what the failed batch copied in). Creating and dropping three
# tables per batch, as before, churned the system catalog ~17,000 times a day.
_STAGE_DDL = """
CREATE TEMP TABLE IF NOT EXISTS stg_events (
    event_id text, event_time timestamptz, event_type text, category text,
    category_source text, category_label_mismatch boolean, session_id text,
    customer_id text, product_id integer, quantity integer, unit_price_ghs numeric(14,2),
    price_status text, device text, city text, event_type_raw text, category_raw text,
    source_file text, line_no integer, landed_at timestamptz) ON COMMIT DELETE ROWS;
CREATE TEMP TABLE IF NOT EXISTS stg_quarantine (
    line_hash text, reason text, raw_line text, source_file text, line_no integer,
    landed_at timestamptz) ON COMMIT DELETE ROWS;
CREATE TEMP TABLE IF NOT EXISTS stg_files (
    source_file text, landed_at timestamptz, has_header boolean, data_lines integer) ON COMMIT DELETE ROWS;
"""

# transient: the transaction rolled back, so the same work can simply be tried again
TRANSIENT = (psycopg.OperationalError, psycopg.errors.SerializationFailure,
             psycopg.errors.DeadlockDetected)
# deterministic: the same batch fails the same way every time (a value the parser
# let through that the database refuses). Not retried; logged with what to do.
DATA_ERRORS = (psycopg.DataError, psycopg.IntegrityError)


class VersionNotActive(RuntimeError):
    """This job's version is no longer the one the database says may write."""

# Insert new events (first-seen wins, also within the batch); only the inserted
# (returned) rows reach the scoreboard; changes to settled minutes are logged.
_INSERT_AND_AGG = """
WITH ins AS (
    INSERT INTO shopper_events (event_id, event_time, event_type, category, category_source,
        category_label_mismatch, session_id, customer_id, product_id, quantity,
        unit_price_ghs, price_status, device, city, event_type_raw, category_raw,
        source_file, line_no, landed_at, query_name, batch_id)
    SELECT DISTINCT ON (event_id)
        event_id, event_time, event_type, category, category_source,
        category_label_mismatch, session_id, customer_id, product_id, quantity,
        unit_price_ghs, price_status, device, city, event_type_raw, category_raw,
        source_file, line_no, landed_at, %(q)s, %(b)s
    FROM stg_events
    ORDER BY event_id, landed_at, source_file, line_no
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_time, category, event_type, quantity, unit_price_ghs, landed_at, session_id
), agg AS (
    SELECT date_trunc('minute', event_time) AS window_start, category,
           count(*) FILTER (WHERE event_type = 'view')        AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_carts,
           count(*) FILTER (WHERE event_type = 'purchase')    AS purchases,
           coalesce(sum(quantity) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_units,
           coalesce(sum(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0) AS purchase_value_ghs,
           count(*) FILTER (WHERE event_type = 'purchase' AND unit_price_ghs IS NULL) AS purchases_price_unknown,
           count(*) FILTER (WHERE landed_at > date_trunc('minute', event_time) + interval '1 minute' + %(settle)s::interval) AS late_events,
           count(*) FILTER (WHERE landed_at > date_trunc('minute', event_time) + interval '1 minute' + %(settle)s::interval
                              AND event_type = 'purchase') AS late_purchases
    FROM ins
    GROUP BY 1, 2
"""

# scoreboard v1: per minute and category; every column is a plain count or sum,
# so a batch's contribution is simply added to the cell
_SCOREBOARD_V1 = """
), sb AS (
    INSERT INTO scoreboard_minute AS s (window_start, category, views, add_to_carts, purchases,
                                        purchase_units, purchase_value_ghs, purchases_price_unknown)
    SELECT window_start, category, views, add_to_carts, purchases, purchase_units,
           purchase_value_ghs, purchases_price_unknown
    FROM agg
    ON CONFLICT (window_start, category) DO UPDATE SET
        views                   = s.views + EXCLUDED.views,
        add_to_carts            = s.add_to_carts + EXCLUDED.add_to_carts,
        purchases               = s.purchases + EXCLUDED.purchases,
        purchase_units          = s.purchase_units + EXCLUDED.purchase_units,
        purchase_value_ghs      = s.purchase_value_ghs + EXCLUDED.purchase_value_ghs,
        purchases_price_unknown = s.purchases_price_unknown + EXCLUDED.purchases_price_unknown,
        updated_at              = clock_timestamp()
    RETURNING 1
"""

# scoreboard v2 (Drill 2, sql/004_scoreboard_v2.sql): also distinct shoppers and
# buyers. Distinct counts cannot be added batch by batch, so the shoppers already
# counted are kept in scoreboard_sessions_v2, and a cell only grows by the
# shoppers (and buyers) that are new to it.
_SCOREBOARD_V2 = """
), sess_in AS (
    SELECT date_trunc('minute', event_time) AS window_start, category, session_id,
           bool_or(event_type = 'purchase') AS bought
    FROM ins WHERE session_id IS NOT NULL
    GROUP BY 1, 2, 3
), sess AS (
    INSERT INTO scoreboard_sessions_v2 AS t (window_start, category, session_id, bought)
    SELECT window_start, category, session_id, bought FROM sess_in
    -- only a shopper's first purchase in the cell changes the row; any other
    -- repeat is not returned, so it adds nothing below
    ON CONFLICT (window_start, category, session_id) DO UPDATE SET bought = true
        WHERE NOT t.bought AND EXCLUDED.bought
    -- xmax = 0 is true only for a freshly inserted row (a new shopper in the cell);
    -- an updated row is an existing shopper who has now bought (a new buyer)
    RETURNING window_start, category, (xmax = 0) AS is_new_shopper, bought
), sdelta AS (
    SELECT window_start, category,
           count(*) FILTER (WHERE is_new_shopper) AS new_shoppers,
           count(*) FILTER (WHERE bought)         AS new_buyers
    FROM sess GROUP BY 1, 2
), sb AS (
    INSERT INTO scoreboard_minute_v2 AS s (window_start, category, views, add_to_carts, purchases,
           purchase_units, purchase_value_ghs, purchases_price_unknown, shoppers, buyers)
    SELECT a.window_start, a.category, a.views, a.add_to_carts, a.purchases, a.purchase_units,
           a.purchase_value_ghs, a.purchases_price_unknown,
           coalesce(d.new_shoppers, 0), coalesce(d.new_buyers, 0)
    -- every sdelta cell comes from the same inserted events as agg: LEFT JOIN, one row per cell
    FROM agg a LEFT JOIN sdelta d USING (window_start, category)
    ON CONFLICT (window_start, category) DO UPDATE SET
        views                   = s.views + EXCLUDED.views,
        add_to_carts            = s.add_to_carts + EXCLUDED.add_to_carts,
        purchases               = s.purchases + EXCLUDED.purchases,
        purchase_units          = s.purchase_units + EXCLUDED.purchase_units,
        purchase_value_ghs      = s.purchase_value_ghs + EXCLUDED.purchase_value_ghs,
        purchases_price_unknown = s.purchases_price_unknown + EXCLUDED.purchases_price_unknown,
        shoppers                = s.shoppers + EXCLUDED.shoppers,
        buyers                  = s.buyers + EXCLUDED.buyers,
        updated_at              = clock_timestamp()
    RETURNING 1
"""

_LATE_AND_RESULT = """
), late AS (
    INSERT INTO scoreboard_late_arrivals (query_name, batch_id, window_start, category, events, purchases)
    SELECT %(q)s, %(b)s, window_start, category, late_events, late_purchases
    FROM agg WHERE late_events > 0
    RETURNING events
)
SELECT (SELECT count(*) FROM ins)                    AS inserted,
       (SELECT count(*) FROM sb)                     AS scoreboard_rows,
       (SELECT coalesce(sum(events), 0) FROM late)   AS late_beyond_threshold
"""

MERGE_SQL = {"v1": _INSERT_AND_AGG + _SCOREBOARD_V1 + _LATE_AND_RESULT,
             "v2": _INSERT_AND_AGG + _SCOREBOARD_V2 + _LATE_AND_RESULT}


class PgSink:
    def __init__(self, conninfo: dict, query_name: str, settle_minutes: int,  # noqa: PLR0913 - settings, the optional ones with defaults
                 statement_timeout_ms: int = 60000, retries: int = 5, scoreboard_version: str = "v1"):
        self.conninfo = conninfo
        self.query_name = query_name
        self.settle = f"{settle_minutes} minutes"
        if scoreboard_version not in MERGE_SQL:
            raise ValueError(f"SCOREBOARD_VERSION must be one of {sorted(MERGE_SQL)}, got {scoreboard_version!r}")
        self.merge_sql = MERGE_SQL[scoreboard_version]
        self.statement_timeout_ms = statement_timeout_ms
        self.retries = retries
        self.scoreboard_version = scoreboard_version
        self.conn = None
        self.has_version_table = None       # learnt on the first connection
        self.fault_before_commit = None     # set only by fault-injection tests

    # ------------------------------------------------------------ connection
    def _connect(self):
        if self.conn is not None and not self.conn.closed:
            return self.conn
        self.conn = psycopg.connect(**self.conninfo, autocommit=False,
                                    application_name=f"kloudkart-{self.query_name}",
                                    connect_timeout=10,
                                    # a dead peer (host gone, network cut mid-batch) is noticed
                                    # in ~25 s instead of the OS default of hours
                                    keepalives=1, keepalives_idle=10, keepalives_interval=5,
                                    keepalives_count=3, tcp_user_timeout=30000)
        with self.conn.cursor() as cur:
            # a stuck database must fail the batch loudly, not hang it forever
            cur.execute(f"SET statement_timeout = {int(self.statement_timeout_ms)}")
            # and a stuck client must not hold locks (the version row, the claim) for ever
            cur.execute("SET idle_in_transaction_session_timeout = 120000")
            cur.execute("SET search_path = kloudkart, public")
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute(_STAGE_DDL)
            if self.has_version_table is None:
                cur.execute("SELECT to_regclass('active_version') IS NOT NULL")
                self.has_version_table = cur.fetchone()[0]
        self.conn.commit()
        return self.conn

    def _retry(self, what, fn):
        """Run fn(conn) in its own transaction, retrying transient errors with back-off."""
        attempt = 0
        while True:
            attempt += 1
            conn = self._connect()
            try:
                result = fn(conn)
                conn.commit()
                return result
            except TRANSIENT as e:
                with contextlib.suppress(Exception):
                    conn.rollback()
                self.close()
                self.conn = None
                if attempt >= self.retries:
                    raise
                wait = min(2 ** attempt, 30)
                log.warning("%s: transient DB error (%s), retry %d/%d in %ss",
                            what, type(e).__name__, attempt, self.retries, wait)
                time.sleep(wait)

    def close(self):
        if self.conn is not None:
            with contextlib.suppress(Exception):
                self.conn.close()

    def already_committed(self, batch_id: int) -> bool:
        return self._retry("already_committed", lambda c: c.execute(
            "SELECT 1 FROM batch_log WHERE query_name=%s AND batch_id=%s",
            (self.query_name, batch_id)).fetchone() is not None)

    def active_version(self):
        """(query_name, scoreboard_version) allowed to write, or None if the database
        predates sql/004 (no active_version table: nothing to enforce)."""
        self._connect()
        if not self.has_version_table:
            return None
        row = self._retry("active_version", lambda c: c.execute(
            "SELECT query_name, scoreboard_version FROM active_version").fetchone())
        return tuple(row) if row else None

    def last_committed_batch(self):
        """Highest batch id this query has committed to the database, or None."""
        return self._retry("last_committed_batch", lambda c: c.execute(
            "SELECT max(batch_id) FROM batch_log WHERE query_name=%s", (self.query_name,)).fetchone()[0])

    def load_catalogue(self):
        return self._retry("load_catalogue", lambda c: c.execute(
            "SELECT product_id, category, list_price_ghs FROM ref_product").fetchall())

    # ----------------------------------------------------------------- write
    def write_batch(self, batch_id: int, started_at, events, quarantine, files, header_lines: int):  # noqa: PLR0913 - the parts of one batch, written in one transaction
        """events/quarantine/files: lists of tuples in EVENT_COLS/QUAR_COLS/FILE_COLS
        order. Returns a metrics dict, or {'skipped': True} if this batch_id had
        already been committed (a replay after a crash)."""
        attempt = 0
        while True:
            attempt += 1
            try:
                return self._write_once(batch_id, started_at, events, quarantine, files, header_lines)
            except DATA_ERRORS as e:
                # nothing was written (rolled back). It will fail the same way on every
                # restart, so say exactly which batch and files, and what to do.
                log.error("batch %s refused by the database (%s: %s). Files: %s. It will fail again "
                          "on restart: quarantine the offending line by hand or add a parser rule "
                          "(runbook section 8b)",
                          batch_id, type(e).__name__, str(e).splitlines()[0][:300],
                          [f[0] for f in files][:10])
                raise
            except TRANSIENT as e:
                # transient: database restarting, network blip, lock conflict.
                # The transaction rolled back, so retrying is safe.
                self.close()
                self.conn = None
                if attempt >= self.retries:
                    raise
                wait = min(2 ** attempt, 30)
                log.warning("batch %s: transient DB error (%s), retry %d/%d in %ss",
                            batch_id, type(e).__name__, attempt, self.retries, wait)
                time.sleep(wait)

    def _write_once(self, batch_id, started_at, events, quarantine, files, header_lines):  # noqa: PLR0913 - same parts as write_batch
        conn = self._connect()
        q, b = self.query_name, batch_id
        try:
            with conn.cursor() as cur:
                # Guard 1: claim the batch. If another run of this batch committed,
                # the PK conflicts and nothing else happens.
                cur.execute(
                    """INSERT INTO batch_log (query_name, batch_id, started_at, files, data_lines,
                           header_lines, valid_rows, inserted, duplicates, quarantined)
                       VALUES (%s, %s, %s, 0, 0, 0, 0, 0, 0, 0)
                       ON CONFLICT (query_name, batch_id) DO NOTHING RETURNING 1""",
                    (q, b, started_at))
                if cur.fetchone() is None:
                    conn.rollback()
                    return {"skipped": True}

                if self.has_version_table:
                    # Fence: still the active version? FOR SHARE makes a version switch
                    # (an UPDATE of this row) wait until this batch has committed, so no
                    # batch of the old version can land after the switch.
                    cur.execute("SELECT query_name, scoreboard_version FROM active_version FOR SHARE")
                    row = cur.fetchone()
                    if row is not None and tuple(row) != (q, self.scoreboard_version):
                        conn.rollback()
                        raise VersionNotActive(f"active version is {row[0]} (scoreboard {row[1]}), "
                                               f"this job is {q} (scoreboard {self.scoreboard_version})")

                with cur.copy(f"COPY stg_events ({', '.join(EVENT_COLS)}) FROM STDIN") as cp:
                    for r in events:
                        cp.write_row(r)
                with cur.copy(f"COPY stg_quarantine ({', '.join(QUAR_COLS)}) FROM STDIN") as cp:
                    for r in quarantine:
                        cp.write_row(r)
                with cur.copy(f"COPY stg_files ({', '.join(FILE_COLS)}) FROM STDIN") as cp:
                    for r in files:
                        cp.write_row(r)

                # Guards 2 + 3: business key insert, scoreboard from RETURNING
                cur.execute(self.merge_sql, {"q": q, "b": b, "settle": self.settle})
                inserted, sb_rows, late = cur.fetchone()

                cur.execute(
                    """INSERT INTO quarantine_events (line_hash, reason, raw_line, source_file,
                           line_no, landed_at, query_name, batch_id)
                       SELECT DISTINCT ON (line_hash) line_hash, reason, raw_line, source_file,
                              line_no, landed_at, %s, %s
                       FROM stg_quarantine ORDER BY line_hash, landed_at, source_file, line_no
                       ON CONFLICT (line_hash) DO NOTHING""", (q, b))
                quarantined_new = cur.rowcount

                cur.execute(
                    """INSERT INTO file_manifest (source_file, landed_at, has_header, data_lines,
                           query_name, batch_id)
                       SELECT source_file, landed_at, has_header, data_lines, %s, %s FROM stg_files
                       ON CONFLICT (source_file) DO NOTHING
                       RETURNING landed_at""", (q, b))
                # latency is measured on files new to the database only: a file read
                # again (a new query version re-reading landing/, Drill 2) landed hours
                # ago and would otherwise look like hours of delay to the freshness alert
                landed = [r[0] for r in cur.fetchall()]
                metrics = {
                    "files": len(files), "files_new": len(landed), "data_lines": len(events) + len(quarantine),
                    "header_lines": header_lines, "valid_rows": len(events),
                    "inserted": inserted, "duplicates": len(events) - inserted,
                    "quarantined": len(quarantine), "quarantined_new": quarantined_new,
                    "scoreboard_rows": sb_rows, "late_beyond_threshold": late,
                }
                cur.execute(
                    """UPDATE batch_log SET files=%s, data_lines=%s, header_lines=%s, valid_rows=%s,
                           inserted=%s, duplicates=%s, quarantined=%s, late_beyond_threshold=%s,
                           min_landed_at=%s, max_landed_at=%s, committed_at=clock_timestamp()
                       WHERE query_name=%s AND batch_id=%s
                       RETURNING committed_at""",
                    (metrics["files"], metrics["data_lines"], header_lines, metrics["valid_rows"],
                     inserted, metrics["duplicates"], metrics["quarantined"], late,
                     min(landed) if landed else None, max(landed) if landed else None, q, b))
                committed_at = cur.fetchone()[0]
            if self.fault_before_commit == batch_id:
                # TEST ONLY (FAULT_INJECT=before_commit:<id>): die with everything
                # written but NOT committed. PostgreSQL must roll it all back.
                log.error("FAULT INJECTION: exiting before COMMIT of batch %s", batch_id)
                os._exit(137)
            conn.commit()
        except BaseException:
            # anything at all (including a kill signal turned into an exception):
            # roll back so the batch is all-or-nothing
            # the connection may already be dead, so the rollback can fail too;
            # the original error is what matters and is re-raised below
            with contextlib.suppress(Exception):
                conn.rollback()
            raise
        metrics["committed_at"] = committed_at
        if landed:
            metrics["worst_latency_s"] = round((committed_at - min(landed)).total_seconds(), 2)
            metrics["best_latency_s"] = round((committed_at - max(landed)).total_seconds(), 2)
        return metrics


def as_utc(dt):
    """Spark hands back naive datetimes in the session time zone (UTC)."""
    return dt.replace(tzinfo=timezone.utc) if dt is not None and dt.tzinfo is None else dt
