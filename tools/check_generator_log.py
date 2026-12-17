"""
check_generator_log.py - independent cross-check of the diagnosis (no Spark).

Compares three things for one generator run:
  1. rows per file as the GENERATOR reported them (its stdout log),
  2. rows per file counted here with Python's csv module,
  3. rows per file as the Spark profiler counted them (profile_<label>.json),
and computes the feed rate (events/second) from file landing times.

Usage:
  python tools/check_generator_log.py <generator.log> <landing folder> <profile.json>
"""
import csv
import json
import re
import statistics
import sys
from pathlib import Path

log_path, folder, profile_path = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])

gen = {}
for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
    m = re.match(r"\s*(events_\d+_\d{8}T\d{6}\.csv)\s+\((\d+) rows\)", line)
    if m:
        gen[m.group(1)] = int(m.group(2))

files = sorted(folder.glob("events_*.csv"))
py = {}
mtimes = []
headerless = 0
for f in files:
    with f.open(newline="", encoding="utf-8") as fh:
        rows = list(csv.reader(fh))
    has_header = bool(rows) and rows[0][:1] == ["event_id"]
    headerless += not has_header
    py[f.name] = len(rows) - (1 if has_header else 0)
    mtimes.append(f.stat().st_mtime)

spark = json.loads(profile_path.read_text())["rows_per_file"]

mism_gen_py = {k: (gen.get(k), py.get(k)) for k in set(gen) | set(py) if gen.get(k) != py.get(k)}
mism_py_spark = {k: (py.get(k), spark.get(k)) for k in set(py) | set(spark) if py.get(k) != spark.get(k)}

span = max(mtimes) - min(mtimes) if mtimes else 0
# consecutive pairs: the two lists differ in length by one by design
gaps = [b - a for a, b in zip(mtimes, mtimes[1:], strict=False)]
interval = statistics.median(gaps) if gaps else 0
total = sum(py.values())
result = {
    "files_in_folder": len(files),
    "files_in_generator_log": len(gen),
    "rows_generator_log": sum(gen.values()),
    "rows_python_csv": total,
    "rows_spark_profile": sum(spark.values()),
    "headerless_files_python": headerless,
    "files_where_generator_and_python_disagree": mism_gen_py,
    "files_where_python_and_spark_disagree": mism_py_spark,
    "span_first_to_last_file_s": round(span, 1),
    "median_seconds_between_files": round(interval, 2),
    # N files cover (N-1) gaps; add one interval so the last file's rows count
    "events_per_second": round(total / (span + interval), 2) if span else None,
    "rows_per_file_mean": round(total / len(files), 1) if files else None,
}
print(json.dumps(result, indent=2))
