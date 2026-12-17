"""
poller.py - the SIMPLER design: a plain-Python folder poller, no Spark.

Built to give the "is Spark justified at this volume?" question (ADR-006) a fair,
measured answer. Same input folder, same parsing rules (common/pyparse.py), same
database writer and duplicate guards (common/pg_sink.py), same 5 s trigger.

How it stays exactly-once without a checkpoint: the DATABASE is the checkpoint.
  - which files are done = file_manifest (written in the same transaction as the rows)
  - next batch id        = max(batch_id) in batch_log + 1
  Crash before COMMIT -> nothing written, the files are picked up again.
  Crash after COMMIT  -> the files are in file_manifest, never picked up again.
  There is no second store that can drift out of step with the database.

Each cycle lists file NAMES only (cheap), then reads details only for files it has
not seen, and only takes files at least MIN_AGE_S old (2% of the feed's files are
copied in non-atomically, so a brand-new file may still be growing).

Run inside the spark container (python3 + psycopg are there):
  QUERY_NAME=poller_v1 python3 /opt/kloudkart/jobs/poller.py
Stop: create logs/STOP_<QUERY_NAME>, or SIGTERM.
"""
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common.pg_sink import PgSink                     # noqa: E402
from common.pyparse import parse_file                 # noqa: E402

QUERY_NAME = os.environ.get("QUERY_NAME", "poller_v1")
LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
LOG_DIR = os.environ.get("LOG_DIR", "/opt/kloudkart/logs")
TRIGGER_SECONDS = float(os.environ.get("TRIGGER_SECONDS", "5"))
MAX_FILES = int(os.environ.get("MAX_FILES_PER_TRIGGER", "500"))
MIN_AGE_S = float(os.environ.get("MIN_AGE_S", "1"))
SETTLE_MINUTES = int(os.environ.get("SETTLE_MINUTES", "30"))
SCOREBOARD_VERSION = os.environ.get("SCOREBOARD_VERSION", "v1")  # v1 | v2 (sql/004)
CATALOGUE_REFRESH_S = 300
STOP_FILE = os.path.join(LOG_DIR, f"STOP_{QUERY_NAME}")

os.makedirs(LOG_DIR, exist_ok=True)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s",
                    datefmt="%Y-%m-%dT%H:%M:%S",
                    handlers=(logging.StreamHandler(sys.stdout),
                              logging.FileHandler(os.path.join(LOG_DIR, f"{QUERY_NAME}.log"))))
log = logging.getLogger("kloudkart")
stopping = {"flag": False}
signal.signal(signal.SIGTERM, lambda *_: stopping.update(flag=True))


def main():  # noqa: PLR0915 - one polling loop with its setup; splitting it would scatter the stop/skip logic
    sink = PgSink({k.lower()[2:]: os.environ[k] for k in ("PGHOST", "PGPORT", "PGUSER", "PGPASSWORD")}
                  | {"dbname": os.environ["PGDATABASE"]}, QUERY_NAME, SETTLE_MINUTES,
                  scoreboard_version=SCOREBOARD_VERSION)

    def load_seen():
        conn = sink._connect()
        names = {r[0] for r in conn.execute("SELECT source_file FROM file_manifest")}
        conn.commit()
        return names

    seen = load_seen()
    last = sink.last_committed_batch()
    batch_id = 0 if last is None else last + 1
    catalogue, catalogue_at = {}, 0.0
    if os.path.exists(STOP_FILE):
        os.remove(STOP_FILE)
    log.info(json.dumps({"event": "poller_start", "query_name": QUERY_NAME, "landing": LANDING_DIR,
                         "trigger_s": TRIGGER_SECONDS, "min_age_s": MIN_AGE_S,
                         "files_already_loaded": len(seen), "next_batch_id": batch_id}))

    while not (stopping["flag"] or os.path.exists(STOP_FILE)):
        cycle_start = time.monotonic()
        if time.monotonic() - catalogue_at > CATALOGUE_REFRESH_S:
            catalogue = {pid: cat for pid, cat, _ in sink.load_catalogue()}
            catalogue_at = time.monotonic()

        # 1. list names only; stat only files not seen before
        t0 = time.perf_counter()
        with os.scandir(LANDING_DIR) as it:
            new = [e for e in it if e.name.startswith("events_") and e.name.endswith(".csv")
                   and e.name not in seen]
        now = time.time()
        ready = []
        for e in new:
            try:
                m = e.stat().st_mtime
            except FileNotFoundError:
                continue
            if now - m >= MIN_AGE_S:
                ready.append((m, e.name, e.path))
        ready.sort()
        ready = ready[:MAX_FILES]
        list_s = time.perf_counter() - t0

        if ready:
            started = datetime.now(timezone.utc)
            t1 = time.perf_counter()
            events, quarantine, files, header_lines = [], [], [], 0
            for mtime, name, path in ready:
                with open(path, encoding="utf-8", newline="") as fh:
                    text = fh.read()
                # millisecond precision, as Spark's file_modification_time
                landed = datetime.fromtimestamp(int(mtime * 1000) / 1000, tz=timezone.utc)
                ev, qu, frow, hl = parse_file(name, text, landed, catalogue)
                events += ev
                quarantine += qu
                files.append(frow)
                header_lines += hl
            parse_s = time.perf_counter() - t1
            m = sink.write_batch(batch_id, started, events, quarantine, files, header_lines)
            if m.get("skipped"):
                # this batch id was committed by an earlier run: trust the database
                log.info(json.dumps({"event": "batch_skipped_already_committed", "batch_id": batch_id}))
                seen = load_seen()
            else:
                seen.update(f[0] for f in files)
                m.update({"event": "batch_committed", "batch_id": batch_id,
                          "list_s": round(list_s, 3), "parse_s": round(parse_s, 3),
                          "total_s": round(time.perf_counter() - t0, 3),
                          "committed_at": m["committed_at"].isoformat()})
                log.info(json.dumps(m, default=str))
            batch_id += 1
        time.sleep(max(0.0, TRIGGER_SECONDS - (time.monotonic() - cycle_start)))

    sink.close()
    log.info(json.dumps({"event": "poller_stopped_cleanly"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
