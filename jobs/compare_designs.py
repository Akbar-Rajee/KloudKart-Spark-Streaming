"""
compare_designs.py - do two pipeline runs agree on the data? (runs in the spark container)

  --mode files   both runs read the SAME files: every event column must match
                 (except lineage: ingested_at, query_name, batch_id), the same
                 quarantined lines (by hash) with the same reasons, the same files
                 and line counts, and the same scoreboard.
  --mode cohort  both runs read DIFFERENT files generated from the same cohort
                 (load test: same events, different event_time and file names):
                 compares the time-independent columns and per-reason counts.

  python3 compare_designs.py --a kloudkart --b kloudkart_load_poller --mode files
  python3 compare_designs.py --a kloudkart_load_spark --qa load_spark_x3 \
                             --b kloudkart_load_poller --qb load_poller_x3 --mode cohort
"""
import argparse
import json
import os
import sys

import psycopg

ap = argparse.ArgumentParser()
ap.add_argument("--a", required=True, help="database of run A")
ap.add_argument("--b", required=True, help="database of run B")
ap.add_argument("--qa", help="query_name filter for A (default: all)")
ap.add_argument("--qb", help="query_name filter for B (default: all)")
ap.add_argument("--mode", choices=["files", "cohort"], default="files")
args = ap.parse_args()

STRICT = ["event_id", "event_time", "event_type", "category", "category_source",
          "category_label_mismatch", "session_id", "customer_id", "product_id", "quantity",
          "unit_price_ghs", "price_status", "device", "city", "event_type_raw", "category_raw",
          "source_file", "line_no", "landed_at"]
COHORT = ["event_id", "event_type", "category", "category_source", "category_label_mismatch",
          "session_id", "customer_id", "product_id", "quantity", "unit_price_ghs",
          "price_status", "device", "city", "event_type_raw", "category_raw"]
cols = STRICT if args.mode == "files" else COHORT


def fetch(db, q):
    c = psycopg.connect(host=os.environ["PGHOST"], port=os.environ["PGPORT"], dbname=db,
                        user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"])
    c.execute("SET search_path = kloudkart")
    w, p = ("WHERE query_name = %s", (q,)) if q else ("", ())
    ev = {r[0]: r for r in c.execute(f"SELECT {', '.join(cols)} FROM shopper_events {w}", p)}
    if args.mode == "files":
        qu = dict(c.execute(f"SELECT line_hash, reason FROM quarantine_events {w}", p).fetchall())
    else:
        qu = dict(c.execute(f"SELECT reason, count(*) FROM quarantine_events {w} GROUP BY 1", p).fetchall())
    fm = dict(c.execute(f"SELECT source_file, data_lines FROM file_manifest {w}", p).fetchall())
    tot = c.execute(f"""SELECT count(*), count(*) FILTER (WHERE event_type='purchase'),
                               coalesce(sum(quantity*unit_price_ghs) FILTER (WHERE event_type='purchase'),0)
                        FROM shopper_events {w}""", p).fetchone()
    sb = c.execute("""SELECT coalesce(sum(views),0), coalesce(sum(add_to_carts),0),
                             coalesce(sum(purchases),0), coalesce(sum(purchase_value_ghs),0)
                      FROM scoreboard_minute""").fetchone()
    mism = c.execute("SELECT count(*) FROM v_scoreboard_mismatch").fetchone()[0]
    c.close()
    return ev, qu, fm, tot, sb, mism


A, B = fetch(args.a, args.qa), fetch(args.b, args.qb)
ea, eb = A[0], B[0]
only_a, only_b = sorted(set(ea) - set(eb)), sorted(set(eb) - set(ea))
diff_cols = {}
for k in set(ea) & set(eb):
    for i, c in enumerate(cols):
        if ea[k][i] != eb[k][i]:
            d = diff_cols.setdefault(c, {"rows": 0, "example": None})
            d["rows"] += 1
            d["example"] = d["example"] or [k, str(ea[k][i]), str(eb[k][i])]

res = {"mode": args.mode, "a": [args.a, args.qa], "b": [args.b, args.qb],
       "events": [len(ea), len(eb)], "only_in_a": len(only_a), "only_in_b": len(only_b),
       "only_sample": (only_a + only_b)[:5], "column_differences": diff_cols,
       "quarantine_same": A[1] == B[1], "quarantine": [len(A[1]) if args.mode == "files" else A[1],
                                                       len(B[1]) if args.mode == "files" else B[1]],
       "totals_events_purchases_value": [[A[3][0], A[3][1], str(A[3][2])], [B[3][0], B[3][1], str(B[3][2])]],
       "scoreboard_mismatch_rows": [A[5], B[5]]}
if args.mode == "files":
    res["files_same"] = A[2] == B[2]
    res["files"] = [len(A[2]), len(B[2])]
    res["scoreboard_same"] = A[4] == B[4]
res["AGREE"] = (not only_a and not only_b and not diff_cols and res["quarantine_same"]
                and A[3] == B[3] and A[5] == 0 and B[5] == 0
                and (args.mode == "cohort" or (res["files_same"] and res["scoreboard_same"])))
print(json.dumps(res, indent=2, default=str))
sys.exit(0 if res["AGREE"] else 1)
