"""Integration test of the PostgreSQL sink (jobs/common/pg_sink.py) on a SCRATCH database.

Never point it at the live database: it writes test rows and kills its own connection.
tests/run_db_integration.sh creates the scratch database from sql/001-007, runs this
inside the Spark container (python3 + psycopg) and drops the scratch database again.

Checks
  1 a batch commits; the staging tables are empty after it (session temp tables reused)
  2 a replayed batch id is skipped and changes nothing
  3 a quarantined line with a NUL character (stored copy sanitised) is accepted
  4 sql/007's quarantine reasons: the new ones accepted, an unknown one refused
  5 version fence: a job whose version is no longer active writes nothing, raises VersionNotActive
  6 version fence: switching the version waits for the batch in flight (FOR SHARE)
  7 a value the database refuses fails the batch cleanly: nothing of it is written
  8 a killed connection between batches is retried transparently
Exit 0 = all pass.
"""
import hashlib
import os
import sys
import threading
import time
from datetime import datetime, timezone

import psycopg

sys.path.insert(0, "/opt/kloudkart/jobs")
from common.pg_sink import EVENT_COLS, PgSink, VersionNotActive  # noqa: E402
from common.rules import NUL, sanitise_for_storage  # noqa: E402

DB = os.environ["PGDATABASE"]
if not DB.endswith("_test"):
    sys.exit(f"refusing to run against {DB!r}: the scratch database name must end in _test")

CONN = {"host": os.environ["PGHOST"], "port": os.environ["PGPORT"], "user": os.environ["PGUSER"],
        "password": os.environ["PGPASSWORD"], "dbname": DB}
NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
HOLD_S = 1.5                     # check 6: how long the "batch in flight" holds the version row
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}{('  ' + detail) if detail else ''}", flush=True)


def admin():
    return psycopg.connect(**CONN, autocommit=True)


def event(eid, qty=1, source="events_t1.csv", line_no=2):
    row = {"event_id": eid, "event_time": NOW, "event_type": "purchase", "category": "Fashion",
           "category_source": "catalogue", "category_label_mismatch": False, "session_id": "s-1",
           "customer_id": "c-1", "product_id": 101, "quantity": qty, "unit_price_ghs": 10,
           "price_status": "ok", "device": "ios", "city": "Accra", "event_type_raw": "purchase",
           "category_raw": "Fashion", "source_file": source, "line_no": line_no, "landed_at": NOW}
    return tuple(row[c] for c in EVENT_COLS)


def count(sql, *a):
    with admin() as c:
        return c.execute(sql, a).fetchone()[0]


def set_active(q, sb):
    with admin() as c:
        c.execute("SET search_path = kloudkart")
        if c.execute("UPDATE active_version SET query_name=%s, scoreboard_version=%s", (q, sb)).rowcount == 0:
            c.execute("INSERT INTO active_version (query_name, scoreboard_version) VALUES (%s, %s)", (q, sb))


set_active("t_v2", "v2")
sink = PgSink(CONN, "t_v2", 30, scoreboard_version="v2")

# 1 commit, staging tables emptied and reused
m1 = sink.write_batch(0, NOW, [event("e-0000000000001")], [], [("events_t1.csv", NOW, True, 1)], 1)
m2 = sink.write_batch(1, NOW, [event("e-0000000000002", source="events_t2.csv")], [],
                      [("events_t2.csv", NOW, True, 1)], 1)
with sink.conn.cursor() as cur:
    left = cur.execute("SELECT (SELECT count(*) FROM stg_events) + (SELECT count(*) FROM stg_files)").fetchone()[0]
sink.conn.commit()
check("1 batches commit; staging tables reused and emptied at commit",
      m1["inserted"] == 1 and m2["inserted"] == 1 and left == 0, f"left in staging: {left}")

# 2 replay
before = count("SELECT count(*) FROM kloudkart.shopper_events")
r = sink.write_batch(1, NOW, [event("e-0000000000009")], [], [], 0)
check("2 replayed batch id is skipped", r.get("skipped") is True
      and count("SELECT count(*) FROM kloudkart.shopper_events") == before)

# 3 NUL line, sanitised copy, hash of the original
bad = f"e-0000000000003,2026-12-18 11:59:00,s-1,c-1,101,Fashion,view,1,1.00,GHS,ios,Ac{NUL}cra"
h = hashlib.sha256(bad.encode("utf-8")).hexdigest()
sink.write_batch(2, NOW, [], [(h, "contains_nul", sanitise_for_storage(bad), "events_t3.csv", 2, NOW)],
                 [("events_t3.csv", NOW, True, 1)], 1)
stored = count("SELECT raw_line FROM kloudkart.quarantine_events WHERE line_hash = %s", h)
check("3 NUL line quarantined, stored copy sanitised", stored == sanitise_for_storage(bad))

# 4 reasons allowed by sql/007
try:
    with admin() as c:
        c.execute("INSERT INTO kloudkart.quarantine_events (line_hash, reason, raw_line, source_file, line_no, "
                  "landed_at, query_name, batch_id) VALUES ('h-q', 'implausible_quantity', 'x', 'f', 1, now(), 't', 0)")
    new_ok = True
except psycopg.Error:
    new_ok = False
try:
    with admin() as c:
        c.execute("INSERT INTO kloudkart.quarantine_events (line_hash, reason, raw_line, source_file, line_no, "
                  "landed_at, query_name, batch_id) VALUES ('h-x', 'no_such_reason', 'x', 'f', 1, now(), 't', 0)")
    unknown_refused = False
except psycopg.errors.CheckViolation:
    unknown_refused = True
check("4 new quarantine reasons accepted, unknown refused", new_ok and unknown_refused)

# 5 fence: an old version writes nothing
old = PgSink(CONN, "t_v1", 30, scoreboard_version="v1")
try:
    old.write_batch(0, NOW, [event("e-0000000000004", source="events_t4.csv")], [],
                    [("events_t4.csv", NOW, True, 1)], 1)
    fenced = False
except VersionNotActive:
    fenced = True
check("5 inactive version refused, nothing written", fenced
      and count("SELECT count(*) FROM kloudkart.batch_log WHERE query_name='t_v1'") == 0
      and count("SELECT count(*) FROM kloudkart.shopper_events WHERE event_id='e-0000000000004'") == 0)
old.close()

# 6 fence: a version switch waits for the batch in flight
holder = psycopg.connect(**CONN)
holder.execute("SELECT 1 FROM kloudkart.active_version FOR SHARE")     # like a batch mid-transaction
done = {}


def switch():
    t = time.time()
    set_active("t_v3", "v2")
    done["waited"] = time.time() - t


th = threading.Thread(target=switch)
th.start()
time.sleep(HOLD_S)
blocked = th.is_alive()
holder.commit()
th.join(10)
holder.close()
check("6 version switch waits for the batch in flight", blocked and done.get("waited", 0) >= HOLD_S - 0.1,
      f"waited {done.get('waited', 0):.1f} s")
set_active("t_v2", "v2")

# 7 a refused value: clean failure, nothing written
try:
    sink.write_batch(3, NOW, [event("e-0000000000005", qty=0, source="events_t5.csv")], [],
                     [("events_t5.csv", NOW, True, 1)], 1)
    refused = False
except psycopg.IntegrityError:
    refused = True
check("7 refused value fails the batch atomically", refused
      and count("SELECT count(*) FROM kloudkart.batch_log WHERE query_name='t_v2' AND batch_id=3") == 0
      and count("SELECT count(*) FROM kloudkart.file_manifest WHERE source_file='events_t5.csv'") == 0)

# 8 connection killed between batches: retried
with admin() as c:
    c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
              "WHERE application_name = 'kloudkart-t_v2' AND pid <> pg_backend_pid()")
sink.retries = 3
m = sink.write_batch(4, NOW, [event("e-0000000000006", source="events_t6.csv")], [],
                     [("events_t6.csv", NOW, True, 1)], 1)
check("8 killed connection retried transparently", m.get("inserted") == 1)
sink.close()

print(f"\n{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
