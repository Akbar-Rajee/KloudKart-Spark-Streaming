"""Collects one load-test step's numbers into one JSON line (called by load_test.sh)."""
import argparse
import json
import re
from pathlib import Path
import statistics as st

ap = argparse.ArgumentParser()
for a in ("design", "step", "query", "gen", "stats", "sql", "batch"):
    ap.add_argument(f"--{a}", required=True)
for a in ("rate", "files", "flash", "gen-seconds", "drained-after"):
    ap.add_argument(f"--{a}", type=float, required=True)
a = ap.parse_args()

gen = Path(a.gen).read_text(encoding="utf-8", errors="replace")
m = re.search(r"achieved ([\d,]+) events/s", gen)
rows = re.search(r"(\d+) file\(s\), (\d+) row\(s\) written", gen)


def mem_mib(s):
    v, unit = re.match(r"([\d.]+)\s*([KMG]i?B)", s).groups()
    return float(v) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "KB": 1 / 1000, "MB": 1, "GB": 1000}[unit]


cpu = {"spark": [], "db": []}
mem = {"spark": [], "db": []}
STATS_FIELDS = 4   # unix time, container, CPU %, memory (tools/load_test.sh sampler)
for line in Path(a.stats).read_text(encoding="utf-8").splitlines():
    p = line.strip().split(",")
    if len(p) < STATS_FIELDS:
        continue
    k = "spark" if "spark" in p[1] else "db"
    cpu[k].append(float(p[2].rstrip("%")))
    mem[k].append(mem_mib(p[3].split("/")[0].strip()))

# consumer-side timing from its own log: Spark's folder listing or the poller's
listing = []
for line in Path(f"logs/{a.query}.log").read_text(encoding="utf-8").splitlines():
    j = re.search(r"(\{.*\})", line)
    if not j:
        continue
    d = json.loads(j.group(1))
    if d.get("event") == "progress" and "latestOffset" in d.get("duration_ms", {}):
        listing.append(d["duration_ms"]["latestOffset"] / 1000)
    elif d.get("event") == "batch_committed" and "list_s" in d:
        listing.append(d["list_s"])


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 2) if xs else None


out = {"design": a.design, "step": a.step, "query": a.query, "flash": bool(a.flash),
       "asked_events_per_s": a.rate,
       "achieved_events_per_s": int(m.group(1).replace(",", "")) if m else None,
       "files_written": int(rows.group(1)) if rows else None,
       "rows_written": int(rows.group(2)) if rows else None,
       "generator_seconds": a.gen_seconds,
       "caught_up_s_after_feed_stopped": a.drained_after,
       "latency": json.loads(a.sql), "batches": json.loads(a.batch),
       "listing_s": {"p50": pct(listing, .5), "p95": pct(listing, .95), "max": max(listing) if listing else None},
       "spark_container_cpu_pct": {"avg": round(st.mean(cpu["spark"]), 1) if cpu["spark"] else None,
                                   "max": max(cpu["spark"], default=None)},
       "spark_container_mem_mib_max": round(max(mem["spark"], default=0)),
       "db_cpu_pct": {"avg": round(st.mean(cpu["db"]), 1) if cpu["db"] else None, "max": max(cpu["db"], default=None)},
       "db_mem_mib_max": round(max(mem["db"], default=0)),
       "machine": "spark container 2 CPU / 4 GiB (CPU% is of one core: 200% = both); db unpinned; "
                  "host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop WSL2"}
print(json.dumps(out))
