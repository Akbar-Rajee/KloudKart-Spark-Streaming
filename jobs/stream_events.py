"""
stream_events.py - Kloud Kart live shopper events: landing folder -> PostgreSQL.

A Spark Structured Streaming query (not a timed script): it watches the landing
folder, and every trigger picks up the files that arrived since the last one,
parses them with the shared parser, and writes each micro-batch to PostgreSQL in
one idempotent transaction (see common/pg_sink.py).

Run (inside the Spark container):
    spark-submit /opt/kloudkart/jobs/stream_events.py

Configuration (environment variables, all optional except the PG* ones that
docker compose injects from .env):
    QUERY_NAME             shopper_events_v1   names the checkpoint + sentinel rows
    SOURCE                 folder              folder | kafka (stretch)
    SCOREBOARD_VERSION     v1                  v1 | v2: which board the batch writes (runbook section 6)
    CLEAN_SOURCE           off                 archive: move each file to ARCHIVE_DIR once its batch
                                               has committed (docker compose sets archive, 2026-12-18)
    ARCHIVE_DIR            /opt/kloudkart/landing/_archive
    TRIGGER_SECONDS        5                   how often to look for new files
    MAX_FILES_PER_TRIGGER  500                 bounds a catch-up batch after downtime
    SETTLE_MINUTES         30                  late-data threshold (ADR-003)
    MAX_CONSECUTIVE_FAILURES 6                 give up after this many failures in a row with no
                                               batch committed in between (a batch that always fails)
    MAX_RESTARTS           10                  ... or this many failures within RESTART_WINDOW_S
    RESTART_WINDOW_S       600                 (common/rules.py RestartPolicy)

Exit codes: 0 stopped cleanly; 1 gave up after repeated failures; 3 refused to
start or stopped writing (another version is active, or checkpoint and database disagree).

Stop gracefully: create  logs/STOP_<QUERY_NAME>  (the job finishes the batch in
flight and exits), or send SIGTERM. A hard kill (-9) is also safe: every write
is idempotent, so the restart simply replays or skips the batch in flight.
"""
import hashlib
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.errors import StreamingQueryException  # noqa: E402

from common.parsing import apply_catalogue, classify_lines, explode_lines, parse_events  # noqa: E402
from common.pg_sink import EVENT_COLS, PgSink, VersionNotActive, as_utc  # noqa: E402
from common.rules import ALLOWED_CATEGORIES, RestartPolicy, sanitise_for_storage  # noqa: E402

# ------------------------------------------------------------------ config
QUERY_NAME = os.environ.get("QUERY_NAME", "shopper_events_v1")
SOURCE = os.environ.get("SOURCE", "folder")
LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
SCOREBOARD_VERSION = os.environ.get("SCOREBOARD_VERSION", "v1")  # v1 | v2 (sql/004, runbook section 6)
CLEAN_SOURCE = os.environ.get("CLEAN_SOURCE", "off")            # off | archive
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/landing/_archive")
LOG_DIR = os.environ.get("LOG_DIR", "/opt/kloudkart/logs")
TRIGGER_SECONDS = int(os.environ.get("TRIGGER_SECONDS", "5"))
MAX_FILES_PER_TRIGGER = int(os.environ.get("MAX_FILES_PER_TRIGGER", "500"))
SETTLE_MINUTES = int(os.environ.get("SETTLE_MINUTES", "30"))
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("MAX_CONSECUTIVE_FAILURES", "6"))
MAX_RESTARTS = int(os.environ.get("MAX_RESTARTS", "10"))
RESTART_WINDOW_S = int(os.environ.get("RESTART_WINDOW_S", "600"))
CATALOGUE_REFRESH_S = 300
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "shopper-events")
# The queue carries no header line and may split one producer batch across micro-batches,
# so the expected row width gets a floor: the 12 columns of the published header (ADR-006).
MIN_EXPECTED_TOKENS = 12 if SOURCE == "kafka" else None

# TEST ONLY. Crash at an exact point to prove recovery, e.g.
#   FAULT_INJECT=before_commit:12   die after writing batch 12, before COMMIT
#   FAULT_INJECT=after_commit:12    die after COMMIT, before Spark marks batch 12 done
# Unset in normal operation.
FAULT_INJECT = os.environ.get("FAULT_INJECT", "")

CHECKPOINT = os.path.join(CHECKPOINT_DIR, QUERY_NAME)
STOP_FILE = os.path.join(LOG_DIR, f"STOP_{QUERY_NAME}")
STATUS_FILE = os.path.join(LOG_DIR, f"status_{QUERY_NAME}.json")
os.makedirs(LOG_DIR, exist_ok=True)

# ------------------------------------------------------------------ logging
log = logging.getLogger("kloudkart")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s", "%Y-%m-%dT%H:%M:%S")
_fmt.converter = time.gmtime
for h in (logging.StreamHandler(sys.stdout),
          logging.FileHandler(os.path.join(LOG_DIR, f"{QUERY_NAME}.log"))):
    h.setFormatter(_fmt)
    log.addHandler(h)


def now_utc():
    return datetime.now(timezone.utc)


# ------------------------------------------------------------------- spark
spark = (SparkSession.builder.appName(f"kloudkart-{QUERY_NAME}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")      # 2 pinned cores
         .config("spark.sql.streaming.metricsEnabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

sink = PgSink({k.lower()[2:]: os.environ[k] for k in ("PGHOST", "PGPORT", "PGUSER", "PGPASSWORD")}
              | {"dbname": os.environ["PGDATABASE"]},
              QUERY_NAME, SETTLE_MINUTES, scoreboard_version=SCOREBOARD_VERSION)

_fault_kind, _, _fault_batch = FAULT_INJECT.partition(":")
FAULT_AFTER_COMMIT = int(_fault_batch) if _fault_kind == "after_commit" else None
if _fault_kind == "before_commit":
    sink.fault_before_commit = int(_fault_batch)

_catalogue = {"df": None, "loaded": 0.0}
# per run of the query: batches committed (progress, for the restart policy), whether
# the first batch has been checked for a replay, and an exit code a batch asks for
_run = {"commits": 0, "replay_checked": False, "exit_code": None}


def catalogue_df():
    """Product reference, reloaded every 5 minutes (it is 26 rows: broadcast).

    A product whose category the events table would refuse (its CHECK constraint)
    is left out and logged, so one bad catalogue row cannot fail every batch; its
    events fall back to their own label, as for any product the catalogue lacks."""
    if _catalogue["df"] is None or time.time() - _catalogue["loaded"] > CATALOGUE_REFRESH_S:
        rows = sink.load_catalogue()
        good = [(int(p), c, lp) for p, c, lp in rows if c in ALLOWED_CATEGORIES]
        if len(good) < len(rows):
            log.error(json.dumps({"event": "catalogue_rows_ignored",
                                  "rows": [[p, c] for p, c, _ in rows if c not in ALLOWED_CATEGORIES][:20],
                                  "reason": "category not one of " + ", ".join(ALLOWED_CATEGORIES)}))
        df = spark.createDataFrame(
            good, "product_id INT, catalogue_category STRING, list_price_ghs DECIMAL(14,2)").cache()
        df.count()
        old, _catalogue["df"] = _catalogue["df"], df
        if old is not None:
            old.unpersist()                   # release the previous copy (one every 5 min)
        _catalogue["loaded"] = time.time()
        log.info("catalogue loaded: %d products", len(good))
    return _catalogue["df"]


# ------------------------------------------------------------------ source
def build_source():
    """Returns a streaming DataFrame of LINES: source_file, landed_at, line_no, raw_line."""
    if SOURCE == "folder":
        # wholetext MUST be the keyword argument: .text() has its own wholetext=False
        # default that silently overrides an earlier .option("wholetext", "true").
        # (Found 2026-12-17 by the Spark-vs-poller comparison: every line_no was 1.)
        reader = spark.readStream.option("maxFilesPerTrigger", MAX_FILES_PER_TRIGGER)
        if CLEAN_SOURCE == "archive":
            # move each file out of the watched folder after its batch commits, so the
            # per-trigger listing stays small (ADR-005; load test showed listing cost
            # grows with folder size). Files keep their full path under ARCHIVE_DIR.
            reader = reader.option("cleanSource", "archive").option("sourceArchiveDir", ARCHIVE_DIR)
        files = (reader
                 .text(f"{LANDING_DIR}/events_*.csv",         # top level only; ignores .partial and _diag/
                       wholetext=True)                        # one row per file: we split lines ourselves
                 .select("value",
                         F.col("_metadata.file_name").alias("source_file"),
                         F.col("_metadata.file_modification_time").alias("landed_at")))
        return explode_lines(files)
    if SOURCE == "kafka":
        from common.kafka_source import kafka_lines  # noqa: PLC0415 - optional (stretch) source: imported only when used
        return kafka_lines(spark, KAFKA_BOOTSTRAP, KAFKA_TOPIC, MAX_FILES_PER_TRIGGER)
    raise SystemExit(f"unknown SOURCE={SOURCE}")


# --------------------------------------------------------------- the batch
def process_batch(lines_df, batch_id: int):
    started = now_utc()
    t0 = time.perf_counter()
    if not _run["replay_checked"]:
        # Only the first batch after a (re)start can be a replay of a batch whose
        # effects are already in the database (the job died between the DB commit and
        # Spark's own). Skip its Spark work. Later batches need no extra round trip:
        # the claim in write_batch refuses a replay anyway.
        _run["replay_checked"] = True
        if sink.already_committed(batch_id):
            log.info(json.dumps({"event": "batch_skipped_already_committed", "batch_id": batch_id}))
            return

    classified = classify_lines(lines_df, MIN_EXPECTED_TOKENS).persist()
    try:
        parsed = apply_catalogue(parse_events(classified), catalogue_df())
        out = parsed.select(*[F.col(c) for c in EVENT_COLS],
                            F.col("raw_line"), F.col("quarantine_reason"))
        rows = out.collect()
        stats = [F.min("landed_at").alias("landed_at"),
                 F.max(F.col("file_has_header").cast("int")).alias("has_header"),
                 F.sum((F.col("line_kind") == "data").cast("int")).alias("data_lines"),
                 F.sum((F.col("line_kind") == "header").cast("int")).alias("header_lines")]
        if "file_complete" in classified.columns:            # folder source only
            stats.append(F.min(F.col("file_complete").cast("int")).alias("complete"))
        files = classified.groupBy("source_file").agg(*stats).collect()
    finally:
        classified.unpersist()
    t_spark = time.perf_counter() - t0

    partial = [f["source_file"] for f in files if f.asDict().get("complete") == 0]
    if partial:
        # read while still being copied? Its remaining lines are never read again.
        # Reconcile names it (C1/C6); runbook section 8, "A file was read half-copied".
        log.error(json.dumps({"event": "file_possibly_partial", "batch_id": batch_id,
                              "files": partial[:20], "count": len(partial)}))

    events, quarantine = [], []
    ev_idx = {c: i for i, c in enumerate(EVENT_COLS)}
    for r in rows:
        if r["quarantine_reason"] is None:
            t = list(r[:len(EVENT_COLS)])
            t[ev_idx["event_time"]] = as_utc(t[ev_idx["event_time"]])
            t[ev_idx["landed_at"]] = as_utc(t[ev_idx["landed_at"]])
            events.append(t)
        else:
            # hash of the line exactly as read (Spark strings are UTF-8, as here); only the
            # quarantined ~1 % need one, so it is computed here, not in Spark for every row
            raw = r["raw_line"]
            quarantine.append((hashlib.sha256(raw.encode("utf-8")).hexdigest(), r["quarantine_reason"],
                               sanitise_for_storage(raw), r["source_file"], r["line_no"],
                               as_utc(r["landed_at"])))
    file_rows = [(f["source_file"], as_utc(f["landed_at"]), bool(f["has_header"]), int(f["data_lines"]))
                 for f in files]
    header_lines = sum(int(f["header_lines"]) for f in files)

    try:
        m = sink.write_batch(batch_id, started, events, quarantine, file_rows, header_lines)
    except VersionNotActive as e:
        # another version was made active while this one ran (runbook section 6):
        # nothing of this batch was written. Stop for good, do not restart.
        _run["exit_code"] = 3
        log.error(json.dumps({"event": "version_not_active", "batch_id": batch_id, "detail": str(e),
                              "fix": "this version must stop; start the active one (runbook section 6)"}))
        raise
    if m.get("skipped"):
        log.info(json.dumps({"event": "batch_skipped_already_committed", "batch_id": batch_id}))
        return
    m.update({"event": "batch_committed", "batch_id": batch_id,
              "spark_s": round(t_spark, 3), "total_s": round(time.perf_counter() - t0, 3),
              "committed_at": m["committed_at"].isoformat()})
    _run["commits"] += 1
    log.info(json.dumps(m))
    if batch_id == FAULT_AFTER_COMMIT:
        # TEST ONLY: the database has the batch, Spark has not recorded it as
        # done. On restart Spark replays this batch; the sentinel must skip it.
        log.error("FAULT INJECTION: exiting after COMMIT of batch %s", batch_id)
        os._exit(137)


# --------------------------------------------------------------- supervisor
_stopping = {"flag": False}


def _on_signal(signum, _frame):
    log.info("signal %s received: stopping after the batch in flight", signum)
    _stopping["flag"] = True


signal.signal(signal.SIGTERM, _on_signal)
signal.signal(signal.SIGINT, _on_signal)


def write_status(q, state, restarts):
    p = q.lastProgress if q is not None else None
    status = {"query_name": QUERY_NAME, "state": state, "restarts": restarts,
              "heartbeat_utc": now_utc().isoformat(),
              "is_data_available": q.status.get("isDataAvailable") if q is not None else None,
              "message": q.status.get("message") if q is not None else None,
              "last_batch_id": p.get("batchId") if p else None,
              "last_trigger_utc": p.get("timestamp") if p else None,
              "last_input_rows": p.get("numInputRows") if p else None,
              "last_duration_ms": p.get("durationMs") if p else None}
    tmp = STATUS_FILE + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(status, fh, indent=2)
    os.replace(tmp, STATUS_FILE)          # atomic: readers never see half a file


_WARMUP_FILE = ("event_id,event_time,session_id,customer_id,product_id,category,event_type,"
                "quantity,unit_price,currency,device,city\n"
                "e-0000000000001,2026-01-01 00:00:00,s-0,,9001,Fashion,view,1,1.00,GHS,ios,Accra\n"
                "e-0000000000002,not_a_date,s-0,,9001,Fashion,view,1,1.00,GHS,ios,Accra\n")


def warm_up():
    """Run the exact batch plan once on a two-line in-memory file, writing nothing.
    Spark compiles (code-generates) a plan the first time it runs; doing that
    before the query starts takes ~9 s off the first real batch after every
    restart, i.e. off every recovery (measured in docs/reports/latency_report.md)."""
    t0 = time.perf_counter()
    files = spark.createDataFrame([(_WARMUP_FILE, "warmup.csv", datetime(2026, 1, 1))],
                                  "value STRING, source_file STRING, landed_at TIMESTAMP")
    classified = classify_lines(explode_lines(files)).persist()
    parsed = apply_catalogue(parse_events(classified), catalogue_df())
    parsed.select(*[F.col(c) for c in EVENT_COLS], "raw_line", "quarantine_reason").collect()
    (classified.groupBy("source_file")
     .agg(F.min("landed_at"), F.max(F.col("file_has_header").cast("int")),
          F.sum((F.col("line_kind") == "data").cast("int")),
          F.sum((F.col("line_kind") == "header").cast("int")),
          F.min(F.col("file_complete").cast("int"))).collect())
    classified.unpersist()
    log.info(json.dumps({"event": "warm_up_done", "seconds": round(time.perf_counter() - t0, 2)}))


def start_query():
    _run["replay_checked"] = False
    return (build_source().writeStream
            .queryName(QUERY_NAME)
            .foreachBatch(process_batch)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
            .start())


def active_version_guard():
    """Refuse to start unless this job is the version the database says may write.

    Two versions writing at once would split new events between two scoreboards;
    starting the old version by mistake after a cutover would do exactly that.
    The active version is switched with sql/set_active_version.sql (runbook section 6)."""
    active = sink.active_version()
    rec = {"event": "active_version_guard", "this_job": [QUERY_NAME, SCOREBOARD_VERSION],
           "active_in_database": list(active) if active else None}
    if active is None or active == (QUERY_NAME, SCOREBOARD_VERSION):
        log.info(json.dumps({**rec, "result": "ok"}))
        return
    log.error(json.dumps({**rec, "result": "REFUSED",
                          "reason": f"the database says {active[0]} (scoreboard {active[1]}) is the active version, "
                                    f"not {QUERY_NAME} (scoreboard {SCOREBOARD_VERSION})",
                          "fix": "start the active version, or switch it with sql/set_active_version.sql "
                                 "(docs/operations/runbook.md section 6)"}))
    raise SystemExit(3)


def checkpoint_guard():
    """Refuse to start if the checkpoint and the database disagree.

    Every batch (even an empty one) leaves a batch_log row, so the database's last
    batch must equal the checkpoint's last committed batch, or be exactly one ahead
    (job died after the DB commit, before Spark's). Anything else means one side was
    deleted or restored, and starting would LOSE data:
      - checkpoint deleted, same QUERY_NAME: Spark restarts at batch 0, the sentinel
        says "already committed" for 0..N, and new files are skipped for ever;
      - checkpoint older than the database: same, for the gap;
      - database older than the checkpoint: Spark never re-reads those files.
    Fix (docs/operations/runbook.md, "Checkpoint"): start under a NEW QUERY_NAME, or restore the
    matching backup. CHECKPOINT_GUARD=off overrides it (last resort; see runbook)."""
    commits = os.path.join(CHECKPOINT, "commits")
    ids = [int(n) for n in os.listdir(commits) if n.isdigit()] if os.path.isdir(commits) else []
    ckpt_last = max(ids) if ids else None
    db_last = sink.last_committed_batch()
    rec = {"event": "checkpoint_guard", "checkpoint_last_batch": ckpt_last, "database_last_batch": db_last}
    c, d = (-1 if ckpt_last is None else ckpt_last), (-1 if db_last is None else db_last)
    if d in (c, c + 1):
        log.info(json.dumps({**rec, "result": "ok"}))
        return
    if ckpt_last is None:
        why = (f"the checkpoint {CHECKPOINT} is empty but the database already has batches 0..{db_last} "
               f"for {QUERY_NAME}: new input (files or messages) would be skipped as 'already committed'")
    elif d > c:
        why = f"the checkpoint is {d - c} batches behind the database (restored from an old copy?)"
    else:
        why = f"the database is {c - d} batches behind the checkpoint (database restored?): those files would never be loaded"
    if os.environ.get("CHECKPOINT_GUARD", "on").lower() == "off":
        log.warning(json.dumps({**rec, "result": "OVERRIDDEN", "reason": why}))
        return
    log.error(json.dumps({**rec, "result": "REFUSED", "reason": why,
                          "fix": "start under a new QUERY_NAME (see docs/operations/runbook.md, Checkpoint)"}))
    raise SystemExit(3)


def main():
    log.info(json.dumps({"event": "job_start", "query_name": QUERY_NAME, "source": SOURCE,
                         "landing": LANDING_DIR, "checkpoint": CHECKPOINT,
                         "trigger_s": TRIGGER_SECONDS, "max_files_per_trigger": MAX_FILES_PER_TRIGGER,
                         "settle_minutes": SETTLE_MINUTES, "scoreboard_version": SCOREBOARD_VERSION, "spark": spark.version,
                         "fault_inject": FAULT_INJECT or None,
                         "cores": spark.sparkContext.defaultParallelism}))
    if os.path.exists(STOP_FILE):
        os.remove(STOP_FILE)
    active_version_guard()
    checkpoint_guard()
    warm_up()
    policy = RestartPolicy(MAX_CONSECUTIVE_FAILURES, MAX_RESTARTS, RESTART_WINDOW_S)
    last_logged = None
    while True:
        q = start_query()
        log.info(json.dumps({"event": "query_started", "id": str(q.id), "run_id": str(q.runId)}))
        try:
            while q.isActive:
                q.awaitTermination(5)
                p = q.lastProgress
                if p and p.get("batchId") != last_logged and p.get("numInputRows", 0) > 0:
                    last_logged = p.get("batchId")
                    log.info(json.dumps({"event": "progress", "batch_id": p["batchId"],
                                         "input_rows": p["numInputRows"],
                                         "duration_ms": p["durationMs"]}))
                write_status(q, "running", len(policy.failures))
                if _stopping["flag"] or os.path.exists(STOP_FILE):
                    log.info(json.dumps({"event": "graceful_stop_requested"}))
                    q.stop()
                    q.awaitTermination()
                    write_status(None, "stopped", len(policy.failures))
                    log.info(json.dumps({"event": "job_stopped_cleanly"}))
                    sink.close()
                    return 0
            # query ended without an exception and without a stop request
            q.awaitTermination()
        except StreamingQueryException as e:
            msg = str(e).splitlines()[0][:500]
            if _run["exit_code"] is not None:           # a batch asked to stop for good
                write_status(None, "refused", len(policy.failures))
                sink.close()
                return _run["exit_code"]
            give_up, why, wait = policy.on_failure(time.time(), _run["commits"])
            log.error(json.dumps({"event": "query_failed", "failures_in_a_row": policy.consecutive,
                                  "failures_in_window": len(policy.failures), "error": msg}))
            if give_up:
                log.error(json.dumps({"event": "giving_up", "reason": why,
                                      "fix": "read the error above; docs/operations/runbook.md section 8b"}))
                write_status(None, "failed", len(policy.failures))
                sink.close()
                return 1
            write_status(None, "restarting", len(policy.failures))
            time.sleep(wait)                            # back off, then resume from checkpoint


if __name__ == "__main__":
    sys.exit(main())
