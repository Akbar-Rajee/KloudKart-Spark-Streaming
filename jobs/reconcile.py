"""
reconcile.py - proves the database holds exactly what the feed says it should.

INDEPENDENT of the Spark pipeline on purpose: plain Python re-reads every file in
the landing folder and its archive, applies the documented rules (docs/reports/data_findings.md section 3)
with its own code, and compares the expected result with PostgreSQL. If the
pipeline lost, double-counted, or mis-filed anything, a check fails.

Run (inside the Spark container, which has python3 + psycopg; no Spark used):
    python3 /opt/kloudkart/jobs/reconcile.py [--query shopper_events_v1] [--out FILE]

Queue source (ADR-006): dump the topic on the host first (tools/dump_topic.py),
and pass --topic-dump /opt/kloudkart/logs/topic_dump.jsonl. Each producer batch
(message header batch_file) is then a "file", the message offset its line number
and the message timestamp its landing time; the width floor is the 12 published
columns, as in the job. C6 then also checks every message was read exactly once.

Checks
  C1  every distinct valid event in the files is in shopper_events, and nothing else
  C2  every untrustworthy line is in quarantine_events (by line hash), and nothing else
  C3  counts per day x category x event type match
  C4  purchase count and value per day match
  C5  scoreboard equals a GROUP BY over shopper_events (no double counting)
  C6  every file was read whole (manifest line count = lines on disk)
  C7  batch_log adds up: sum(inserted) = rows in shopper_events for the query
  C8  archive is safe (CLEAN_SOURCE=archive): every archived file is in the manifest
      (a file moved before its batch committed would never be counted), and no file
      sits in both landing/ and the archive
Exit code 0 = all checks pass.
"""
import argparse
import csv
import hashlib
import json
import os
import re
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg


def event_files(args):
    """Every delivered file: those still in landing/ plus those the job archived.
    With CLEAN_SOURCE=archive, Spark moves a file to <archive>/<full landing path>/
    once its batch has committed, and the newest file stays in landing/ until a
    later batch. A name in both places (a crash between copy and delete) counts once."""
    archived = {f.name: f for f in Path(args.archive, args.landing.lstrip("/")).glob("events_*.csv")}
    landing = {f.name: f for f in Path(args.landing).glob("events_*.csv")}
    ARCHIVE_STATE.update(archived=set(archived), in_both=sorted(set(archived) & set(landing)))
    found = {**archived, **landing}
    return [found[n] for n in sorted(found)]


ARCHIVE_STATE = {"archived": set(), "in_both": []}   # filled by event_files, judged by C8

ap = argparse.ArgumentParser()
ap.add_argument("--landing", default=os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
ap.add_argument("--archive", default=os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/landing/_archive"),
                help="where the job moves loaded files (CLEAN_SOURCE=archive); they keep their full "
                     "path under it. Files are looked for in --landing AND here")
ap.add_argument("--query", default=None, help="limit C7 to one query name")
ap.add_argument("--wait", type=int, default=90,
                help="with --all: seconds to wait for the job to load every file on disk "
                     "before taking the snapshot (default 90)")
ap.add_argument("--scoreboard", choices=("v1", "v2"), default=None,
                help="which scoreboard C5 checks; default: the active version's (kloudkart.active_version)")
ap.add_argument("--out", default=None, help="also write the JSON result here")
ap.add_argument("--topic-dump", default=None,
                help="reconcile against a dump of the topic (tools/dump_topic.py) instead of landing/")
ap.add_argument("--all", action="store_true",
                help="expect EVERY file on disk to be loaded (use once the feed has stopped "
                     "and the job has caught up). Default: judge only files the job has read, "
                     "and report unread files separately, so a job that is merely behind "
                     "does not fail the check.")
args = ap.parse_args()
T0 = time.time()

TYPES = {"view": "view", "page_view": "view", "product_view": "view",
         "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
         "purchase": "purchase", "checkout": "purchase"}
CATS = {"phones and accessories": "Phones and Accessories", "appliances": "Appliances",
        "fashion": "Fashion", "groceries": "Groceries"}
MIN_TS = datetime(2020, 1, 1, tzinfo=timezone.utc)

conn = psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"],
                       dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                       password=os.environ["PGPASSWORD"])

if args.all:
    # --all compares EVERY file on disk with the database. If the job is still
    # loading the last files, the snapshot below would miss them and C1-C4 would
    # report "missing events" that are merely not committed yet (seen on
    # 2026-12-17: batch 125 committed 1 s after the snapshot). So: wait until every
    # file that is on disk now is in the manifest, THEN take the snapshot.
    conn.autocommit = True
    wanted = ({json.loads(x)["batch_file"] for x in Path(args.topic_dump).read_text(encoding="utf-8").splitlines()}
              if args.topic_dump else {f.name for f in event_files(args)})
    deadline = time.time() + args.wait
    while True:
        loaded = {r[0] for r in conn.execute(
            "SELECT source_file FROM kloudkart.file_manifest WHERE source_file = ANY(%s)", (list(wanted),))}
        if wanted <= loaded or time.time() > deadline:
            break
        time.sleep(3)
    conn.autocommit = False
# one consistent snapshot for every query below, so a batch committing while we
# run cannot make the manifest and the event counts disagree
conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
cur = conn.cursor()
if args.scoreboard is None:
    cur.execute("SELECT to_regclass('kloudkart.active_version') IS NOT NULL")
    if cur.fetchone()[0]:
        cur.execute("SELECT scoreboard_version FROM kloudkart.active_version")
        row = cur.fetchone()
        args.scoreboard = row[0] if row else "v1"
    else:                                   # database predates sql/004
        args.scoreboard = "v1"
cur.execute("SET search_path = kloudkart, public")
cur.execute("SELECT product_id, category FROM ref_product")
CATALOGUE = dict(cur.fetchall())
cur.execute("SELECT source_file, data_lines FROM file_manifest")
MANIFEST = dict(cur.fetchall())


def parse_ts(s):
    s = (s or "").strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"):
        try:
            d = datetime.strptime(s, fmt)
            if fmt.endswith("%z") and not re.search(r"[+-]\d\d:\d\d$", s):
                continue
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    if re.fullmatch(r"\d{12,14}", s):
        return datetime.fromtimestamp(int(s) / 1000, tz=timezone.utc)
    return None


def price(p, cur_):
    p, c = (p or "").strip(), (cur_ or "").strip().upper()
    if not re.fullmatch(r"\d+(\.\d{1,2})?", p) or c not in ("GHS", "GHP"):
        return None
    v = Decimal(p)
    return (v / 100).quantize(Decimal("0.01")) if c == "GHP" else v


def count_fields(line):
    return len(next(csv.reader([line])))


TOPIC_WIDTH_FLOOR = 12   # the published header's columns; the queue carries no header line


def sources():
    """Yields (name, [(line_no, line, landed_at)], width floor) per file on disk,
    or per producer batch on the topic (--topic-dump)."""
    if args.topic_dump:
        groups = {}
        for x in Path(args.topic_dump).read_text(encoding="utf-8").splitlines():
            m = json.loads(x)
            name = m["batch_file"] or f"kafka:{m['topic']}/{m['partition']}"
            groups.setdefault(name, []).append(
                (m["offset"], m["value"], datetime.fromtimestamp(m["timestamp_ms"] / 1000, tz=timezone.utc)))
        for name in sorted(groups):
            if not args.all and name not in MANIFEST:
                skipped_unread.append(name)
                continue
            yield name, sorted(groups[name], key=lambda t: (t[2], t[0])), TOPIC_WIDTH_FLOOR
        return
    for f in event_files(args):
        if not args.all and f.name not in MANIFEST:
            skipped_unread.append(f.name)
            continue
        landed = datetime.fromtimestamp(f.stat().st_mtime, tz=timezone.utc)
        # physical line numbers (1-based, split on \r?\n only), the documented lineage rule
        yield f.name, [(i, ln, landed) for i, ln in
                       enumerate(re.split(r"\r?\n", f.read_bytes().decode("utf-8")), 1) if ln != ""], 0


expected = {}            # event_id -> (sort key, record)
quarantine = {}          # line_hash -> reason
files_on_disk = {}       # name -> data lines
skipped_unread = []
messages_read = 0
for name, numbered, width_floor in sources():
    lines = [ln for _, ln, _ in numbered]
    headers = [ln for ln in lines if ln.startswith("event_id,")]
    width = count_fields(headers[0]) if headers else max(count_fields(ln) for ln in lines)
    width = max(width, width_floor)
    data = [(i, ln, landed) for i, ln, landed in numbered if not ln.startswith("event_id,")]
    files_on_disk[name] = len(data)
    messages_read += len(numbered)
    for line_no, ln, landed in data:
        r = next(csv.reader([ln]))
        h = hashlib.sha256(ln.encode("utf-8")).hexdigest()
        reason = None
        if len(r) < width:
            reason = "truncated_row"
        else:
            r = (r + [""] * 13)[:13]
            ts = parse_ts(r[1])
            qty = r[7].strip()
            if not re.fullmatch(r"e-[0-9a-f]{13}", r[0].strip()):
                reason = "invalid_event_id"
            elif ts is None:
                reason = "invalid_event_time"
            elif not (MIN_TS <= ts <= landed + timedelta(hours=1)):
                reason = "implausible_event_time"
            elif TYPES.get(r[6].strip().lower()) is None:
                reason = "unknown_event_type"
            elif not re.fullmatch(r"-?\d+", qty) or int(qty) < 1:
                reason = "invalid_quantity"
        if reason is None:
            pid = r[4].strip()
            pid = int(pid) if re.fullmatch(r"\d{1,9}", pid) else None
            label = CATS.get(re.sub(r"\s+", " ", r[5].replace("&", "and").strip()).lower())
            category = CATALOGUE.get(pid) or label
            if category is None:
                reason = "unknown_category"
        if reason:
            quarantine.setdefault(h, reason)
            continue
        key = (landed, name, line_no)
        rec = {"event_type": TYPES[r[6].strip().lower()], "category": category,
               "day": ts.date().isoformat(), "qty": int(qty), "price": price(r[8], r[9])}
        eid = r[0].strip()
        if eid not in expected or key < expected[eid][0]:
            expected[eid] = (key, rec)

result = {"checked_at": datetime.now(timezone.utc).isoformat(),
          "source": f"topic dump {args.topic_dump}" if args.topic_dump else f"folder {args.landing} and its archive",
          "mode": "all files on disk" if args.all else "files the job has read",
          "unread_files_excluded": len(skipped_unread),
          "files_on_disk": len(files_on_disk), "data_lines_on_disk": sum(files_on_disk.values()),
          "expected_events": len(expected), "expected_quarantine": len(quarantine), "checks": {}}


def check(name, ok, **detail):
    result["checks"][name] = {"pass": bool(ok), **detail}


# C1 events
cur.execute("SELECT event_id, source_file, line_no FROM shopper_events")
db_src = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
db_ids = set(db_src)
missing, extra = set(expected) - db_ids, db_ids - set(expected)
# lineage: each event must point at the line it was taken from, i.e. the FIRST
# occurrence (earliest landed file, then file name, then line). Catches the
# 2026-12-17 bug where every streamed row claimed line 1.
wrong_line = [k for k in set(expected) & db_ids if db_src[k] != expected[k][0][1:]]
check("C1_events_exact", not missing and not extra and not wrong_line,
      expected=len(expected), in_db=len(db_ids), missing=len(missing), unexpected=len(extra),
      missing_sample=sorted(missing)[:5], wrong_source_line=len(wrong_line),
      wrong_source_line_sample=[[k, *db_src[k], *expected[k][0][1:]] for k in sorted(wrong_line)[:3]])

# C2 quarantine
cur.execute("SELECT line_hash, reason FROM quarantine_events")
db_q = dict(cur.fetchall())
check("C2_quarantine_exact", set(db_q) == set(quarantine) and all(db_q[k] == v for k, v in quarantine.items() if k in db_q),
      expected=len(quarantine), in_db=len(db_q), by_reason=dict(Counter(quarantine.values())))

# C3 day x category x type
exp_c = Counter((r["day"], r["category"], r["event_type"]) for _, r in expected.values())
cur.execute("""SELECT (event_time AT TIME ZONE 'UTC')::date::text, category, event_type, count(*)
               FROM shopper_events GROUP BY 1,2,3""")
db_c = {(d, c, t): n for d, c, t, n in cur.fetchall()}
diff = {f"{k}": (exp_c.get(k, 0), db_c.get(k, 0)) for k in set(exp_c) | set(db_c) if exp_c.get(k, 0) != db_c.get(k, 0)}
check("C3_counts_by_day_category_type", not diff, cells=len(exp_c), differences=diff)

# C4 purchases per day: count and value (known prices)
exp_p = Counter()
exp_v = Counter()
for _, r in expected.values():
    if r["event_type"] == "purchase":
        exp_p[r["day"]] += 1
        if r["price"] is not None:
            exp_v[r["day"]] += r["price"] * r["qty"]
cur.execute("""SELECT (event_time AT TIME ZONE 'UTC')::date::text, count(*),
                      coalesce(sum(quantity * unit_price_ghs), 0)
               FROM shopper_events WHERE event_type = 'purchase' GROUP BY 1""")
db_p = {d: (n, v) for d, n, v in cur.fetchall()}
pdiff = {d: {"expected": (exp_p[d], str(exp_v[d])), "db": [db_p.get(d, (0, 0))[0], str(db_p.get(d, (0, 0))[1])]}
         for d in set(exp_p) | set(db_p)
         if (exp_p[d], exp_v[d]) != (db_p.get(d, (0, 0))[0], db_p.get(d, (0, Decimal(0)))[1])}
check("C4_purchases_per_day", not pdiff,
      per_day={d: {"purchases": exp_p[d], "value_ghs": str(exp_v[d])} for d in sorted(exp_p)}, differences=pdiff)

# C5 scoreboard vs raw
SB_TABLE, SB_MISMATCH = {"v1": ("scoreboard_minute", "v_scoreboard_mismatch"),
                         "v2": ("scoreboard_minute_v2", "v_scoreboard_mismatch_v2")}[args.scoreboard]
cur.execute(f"SELECT count(*) FROM {SB_MISMATCH}")
mm = cur.fetchone()[0]
cur.execute("SELECT coalesce(sum(views+add_to_carts+purchases),0), coalesce(sum(purchases),0) "
            f"FROM {SB_TABLE}")
sb_total, sb_purch = cur.fetchone()
check("C5_scoreboard_equals_raw", mm == 0 and sb_total == len(db_ids), scoreboard=args.scoreboard, mismatched_cells=mm,
      scoreboard_events=int(sb_total), raw_events=len(db_ids), scoreboard_purchases=int(sb_purch))

# C6 files read whole
man = MANIFEST
partial = {k: (man[k], files_on_disk[k]) for k in man if k in files_on_disk and man[k] != files_on_disk[k]}
pending = sorted((set(files_on_disk) - set(man)) | set(skipped_unread))
# with --all, an unread file is a failure too (and is named as the likely cause of
# any C1-C4 differences); without --all, unread files are reported, not judged
check("C6_files_read_whole", not partial and not (args.all and pending),
      note=("job has not loaded every file on disk yet: C1-C4 differences may only mean "
            "'not caught up'; wait and re-run" if args.all and pending else None),
      files_in_manifest=len(man), partially_read=partial,
      not_yet_read=len(pending), not_yet_read_sample=pending[:5])
if args.topic_dump:
    # the queue's own exactly-once-read check: every message on the topic was taken
    # into exactly one committed batch (a batch replayed after a crash is skipped by
    # the batch sentinel, so it is not counted twice)
    cur.execute("SELECT coalesce(sum(data_lines), 0) FROM batch_log WHERE query_name = %s",
                (args.query or "",))
    read_by_job = int(cur.fetchone()[0])
    check("C6b_every_message_read_once", read_by_job == messages_read,
          messages_on_topic=messages_read, lines_in_committed_batches=read_by_job, query=args.query)

# C7 batch log
qf = "WHERE query_name = %s" if args.query else ""
qa = (args.query,) if args.query else ()
cur.execute(f"SELECT coalesce(sum(inserted),0), coalesce(sum(valid_rows),0), coalesce(sum(duplicates),0), count(*) FROM batch_log {qf}", qa)
ins, valid, dups, batches = cur.fetchone()
cur.execute(f"SELECT count(*) FROM shopper_events {qf}", qa)
n_q = cur.fetchone()[0]
check("C7_batch_log_adds_up", ins == n_q and valid == ins + dups, batches=batches,
      sum_inserted=int(ins), rows_in_table=n_q, sum_valid=int(valid), sum_duplicates=int(dups))

# C8 archive safety: Spark archives a file only after its batch has committed, so an
# archived file missing from the manifest would be data lost without any error
if not args.topic_dump:
    archived_unloaded = sorted(ARCHIVE_STATE["archived"] - set(MANIFEST))
    check("C8_archive_safe", not archived_unloaded and not ARCHIVE_STATE["in_both"],
          archive=str(Path(args.archive, args.landing.lstrip("/"))), files_archived=len(ARCHIVE_STATE["archived"]),
          archived_but_not_loaded=len(archived_unloaded), archived_but_not_loaded_sample=archived_unloaded[:5],
          in_landing_and_archive=ARCHIVE_STATE["in_both"][:5])
result["seconds"] = round(time.time() - T0, 1)
result["all_pass"] = all(c["pass"] for c in result["checks"].values())
text = json.dumps(result, indent=2, default=str)
print(text)
if args.out:
    # temp file + rename: a reader never sees a half-written result
    tmp = Path(args.out).with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(args.out)
print("RECONCILIATION", "PASS" if result["all_pass"] else "FAIL", file=sys.stderr)
sys.exit(0 if result["all_pass"] else 1)
