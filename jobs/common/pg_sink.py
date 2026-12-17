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
transaction-local temp tables, then a single set-based INSERT ... SELECT. No
per-row INSERTs.
"""
import logging
import os
import time
from datetime import timezone

import psycopg

log = logging.getLogger("kloudkart.sink")

EVENT_COLS = ["event_id", "event_time", "event_type", "category", "category_source",
              "category_label_mismatch", "session_id", "customer_id", "product_id",
              "quantity", "unit_price_ghs", "price_status", "device", "city",
              "event_type_raw", "category_raw", "source_file", "line_no", "landed_at"]
QUAR_COLS = ["line_hash", "reason", "raw_line", "source_file", "line_no", "landed_at"]
FILE_COLS = ["source_file", "landed_at", "has_header", "data_lines"]

_STAGE_DDL = """
CREATE TEMP TABLE stg_events (
    event_id text, event_time timestamptz, event_type text, category text,
    category_source text, category_label_mismatch boolean, session_id text,
    customer_id text, product_id integer, quantity integer, unit_price_ghs numeric(14,2),
    price_status text, device text, city text, event_type_raw text, category_raw text,
    source_file text, line_no integer, landed_at timestamptz) ON COMMIT DROP;
CREATE TEMP TABLE stg_quarantine (
    line_hash text, reason text, raw_line text, source_file text, line_no integer,
    landed_at timestamptz) ON COMMIT DROP;
CREATE TEMP TABLE stg_files (
    source_file text, landed_at timestamptz, has_header boolean, data_lines integer) ON COMMIT DROP;
"""

# Insert new events (first-seen wins, also within the batch), then add ONLY the
# returned rows to the scoreboard, and log changes to settled minutes.
_MERGE_SQL = """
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
    RETURNING event_time, category, event_type, quantity, unit_price_ghs, landed_at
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


class PgSink:
    def __init__(self, conninfo: dict, query_name: str, settle_minutes: int,
                 statement_timeout_ms: int = 60000, retries: int = 5):
        self.conninfo = conninfo
        self.query_name = query_name
        self.settle = f"{settle_minutes} minutes"
        self.statement_timeout_ms = statement_timeout_ms
        self.retries = retries
        self.conn = None
        self.fault_before_commit = None     # set only by fault-injection tests

    # ------------------------------------------------------------ connection
    def _connect(self):
        if self.conn is not None and not self.conn.closed:
            return self.conn
        self.conn = psycopg.connect(**self.conninfo, autocommit=False,
                                    application_name=f"kloudkart-{self.query_name}",
                                    connect_timeout=10)
        with self.conn.cursor() as cur:
            # a stuck database must fail the batch loudly, not hang it forever
            cur.execute(f"SET statement_timeout = {int(self.statement_timeout_ms)}")
            cur.execute("SET search_path = kloudkart, public")
            cur.execute("SET TIME ZONE 'UTC'")
        self.conn.commit()
        return self.conn

    def close(self):
        if self.conn is not None:
            self.conn.close()

    def already_committed(self, batch_id: int) -> bool:
        conn = self._connect()
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM batch_log WHERE query_name=%s AND batch_id=%s",
                        (self.query_name, batch_id))
            found = cur.fetchone() is not None
        conn.commit()
        return found

    def last_committed_batch(self):
        """Highest batch id this query has committed to the database, or None."""
        conn = self._connect()
        with conn.cursor() as cur:
            cur.execute("SELECT max(batch_id) FROM batch_log WHERE query_name=%s", (self.query_name,))
            last = cur.fetchone()[0]
        conn.commit()
        return last

    def load_catalogue(self):
        conn = self._connect()
        with conn.cursor() as cur:
            cur.execute("SELECT product_id, category, list_price_ghs FROM ref_product")
            rows = cur.fetchall()
        conn.commit()
        return rows

    # ----------------------------------------------------------------- write
    def write_batch(self, batch_id: int, started_at, events, quarantine, files, header_lines: int):
        """events/quarantine/files: lists of tuples in EVENT_COLS/QUAR_COLS/FILE_COLS
        order. Returns a metrics dict, or {'skipped': True} if this batch_id had
        already been committed (a replay after a crash)."""
        attempt = 0
        while True:
            attempt += 1
            try:
                return self._write_once(batch_id, started_at, events, quarantine, files, header_lines)
            except (psycopg.OperationalError, psycopg.errors.SerializationFailure,
                    psycopg.errors.DeadlockDetected) as e:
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

    def _write_once(self, batch_id, started_at, events, quarantine, files, header_lines):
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

                cur.execute(_STAGE_DDL)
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
                cur.execute(_MERGE_SQL, {"q": q, "b": b, "settle": self.settle})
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
                       ON CONFLICT (source_file) DO NOTHING""", (q, b))

                landed = [f[1] for f in files]
                metrics = {
                    "files": len(files), "data_lines": len(events) + len(quarantine),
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
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        metrics["committed_at"] = committed_at
        if landed:
            metrics["worst_latency_s"] = round((committed_at - min(landed)).total_seconds(), 2)
            metrics["best_latency_s"] = round((committed_at - max(landed)).total_seconds(), 2)
        return metrics


def as_utc(dt):
    """Spark hands back naive datetimes in the session time zone (UTC)."""
    return dt.replace(tzinfo=timezone.utc) if dt is not None and dt.tzinfo is None else dt
