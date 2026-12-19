"""Spark parser (jobs/common/parsing.py) vs plain-Python parser (jobs/common/pyparse.py):
the same verdict and the same values for every line.

Lines: crafted edge cases for every quarantine rule and price status (including the
2026-12-18 limits: NUL, huge quantity, implausible price, over-long price), plus a
sample of real delivered files. Also checks that a file without a final newline is
flagged as possibly partial, and that the quarantine hash the job computes in Python
equals Spark's own sha2 of the same line.

Run inside the Spark container (tests/ is not mounted, so copy it in):
  docker compose cp tests/spark_parity_check.py spark:/tmp/spark_parity_check.py
  docker compose exec -T spark spark-submit /tmp/spark_parity_check.py [N_REAL_FILES]
Exit 0 = identical.
"""
import hashlib
import os
import random
import sys
from datetime import datetime, timezone
from pathlib import Path

os.environ["TZ"] = "UTC"
sys.path.insert(0, "/opt/kloudkart/jobs")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.parsing import apply_catalogue, classify_lines, explode_lines, parse_events  # noqa: E402
from common.pyparse import parse_file  # noqa: E402

N_REAL = int(sys.argv[1]) if len(sys.argv) > 1 else 200
LANDING = Path("/opt/kloudkart/landing")
LANDED = datetime(2026, 12, 18, 12, 0)
H = "event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city"
CATALOGUE = {101: "Fashion", 102: "Groceries"}


BASE = {"eid": "e-00000000000a1", "t": "2026-12-18 11:59:00", "pid": "101", "cat": "Fashion",
        "et": "purchase", "q": "1", "p": "10.00", "c": "GHS", "city": "Accra"}


def ln(**changes):
    """One feed line: the base values, with the fields a case changes."""
    v = {**BASE, **changes}
    return f"{v['eid']},{v['t']},s-1,c-1,{v['pid']},{v['cat']},{v['et']},{v['q']},{v['p']},{v['c']},ios,{v['city']}"


CRAFTED = [ln(), ln(city="Ac\x00cra"), ln(q="2147483647"), ln(q="10000"), ln(q="10001"), ln(q="0"),
           ln(q="-3"), ln(q="x"), ln(p="2000000.00"), ln(p="1000000.00"), ln(p="1000000.01"),
           ln(p="150000000", c="GHp"), ln(p="24000", c="GHp"), ln(p="1234567890123", c="USD"),
           ln(p="1234567890123"), ln(p="GHS 240.00"), ln(p="n/a"), ln(c="USD"), ln(eid="bad"),
           ln(t="not a time"), ln(t="2019-12-31 23:59:59"), ln(t="2026-12-18T11:59:00+00:00"),
           ln(t="1797602340000"), ln(t="18/12/2026 11:59"), ln(et="cart_add"), ln(et="refund"),
           ln(pid="999", cat="Phones & Accessories"), ln(pid="999", cat="Toys"),
           ln(city='"Kumasi, Greater Accra"'), ",".join(ln().split(",")[:7])]
crafted_text = H + "\n" + "\n".join(f"{x}" for x in CRAFTED) + "\n"
files = [("crafted.csv", crafted_text), ("no_final_newline.csv", H + "\n" + ln(eid="e-00000000000b1"))]

real = sorted(LANDING.rglob("events_*.csv"))
random.Random(18).shuffle(real)
for f in real[:N_REAL]:
    files.append((f.name, f.read_bytes().decode("utf-8", errors="replace")))

spark = (SparkSession.builder.appName("parity").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
cat_df = spark.createDataFrame([(k, v, None) for k, v in CATALOGUE.items()],
                               "product_id INT, catalogue_category STRING, list_price_ghs DECIMAL(14,2)")
df = spark.createDataFrame([(text, name, LANDED) for name, text in files],
                           "value STRING, source_file STRING, landed_at TIMESTAMP")
classified = classify_lines(explode_lines(df)).cache()
parsed = apply_catalogue(parse_events(classified), cat_df)
rows = parsed.select("source_file", "line_no", "raw_line", "quarantine_reason", "event_type", "category",
                     "quantity", "unit_price_ghs", "price_status", "event_time",
                     F.sha2("raw_line", 256).alias("sha")).collect()
complete = {r["source_file"]: r["c"] for r in
            classified.groupBy("source_file").agg(F.min(F.col("file_complete").cast("int")).alias("c")).collect()}

spark_view = {}
hash_mismatch = 0
for r in rows:
    if hashlib.sha256(r["raw_line"].encode("utf-8")).hexdigest() != r["sha"]:
        hash_mismatch += 1
    v = (r["quarantine_reason"],) if r["quarantine_reason"] else (
        None, r["event_type"], r["category"], r["quantity"], r["unit_price_ghs"], r["price_status"],
        r["event_time"].replace(tzinfo=timezone.utc))
    spark_view[(r["source_file"], r["line_no"])] = v

py_view = {}
landed_utc = LANDED.replace(tzinfo=timezone.utc)
for name, text in files:
    events, quarantine, _, _ = parse_file(name, text, landed_utc, CATALOGUE)
    for e in events:
        py_view[(name, e[17])] = (None, e[2], e[3], e[9], e[10], e[11], e[1])
    for q in quarantine:
        py_view[(name, q[4])] = (q[1],)

diff = [(k, spark_view.get(k), py_view.get(k)) for k in sorted(set(spark_view) | set(py_view))
        if spark_view.get(k) != py_view.get(k)]
reasons = {}
for v in spark_view.values():
    reasons[v[0] or "event"] = reasons.get(v[0] or "event", 0) + 1

print(f"files: {len(files)} ({len(files) - 2} real), lines compared: {len(spark_view)}")
print(f"verdicts: {dict(sorted(reasons.items()))}")
print(f"differences Spark vs Python: {len(diff)}")
for d in diff[:10]:
    print("   ", d)
print(f"Python sha256 == Spark sha2 for every line: {hash_mismatch == 0} ({hash_mismatch} mismatches)")
partial_ok = complete.get("no_final_newline.csv") == 0 and complete.get("crafted.csv") == 1
print(f"file without final newline flagged, complete file not: {partial_ok}")
ok = not diff and hash_mismatch == 0 and partial_ok
print("PARITY", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
