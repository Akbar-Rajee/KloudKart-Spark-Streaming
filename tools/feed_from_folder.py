"""
feed_from_folder.py - replay already-generated files into landing/ at a steady
pace, as NEW deliveries (new names, atomic rename, fresh landing time).

Used by the recovery tests: it gives a live feed of events the database has
never seen, without re-running the generator (a re-run of the same cohort
re-emits the same event_ids, see data_findings.md section 5).

Usage: python tools/feed_from_folder.py <src folder> <first index> <count> [interval_s] [dst]
"""
import datetime as dt
import shutil
import sys
import time
from pathlib import Path

src, first, count = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
interval = float(sys.argv[4]) if len(sys.argv) > 4 else 3.0
dst = Path(sys.argv[5]) if len(sys.argv) > 5 else Path("landing")
files = sorted(src.glob("events_*.csv"))[first:first + count]
for i, f in enumerate(files):
    now = dt.datetime.now(dt.timezone.utc)
    name = f"events_{800000 + first + i:06d}_{now:%Y%m%dT%H%M%S}.csv"
    tmp = dst / f".{name}.partial"
    shutil.copyfile(f, tmp)
    tmp.rename(dst / name)
    print(f"{now:%H:%M:%S} {f.name} -> {name}", flush=True)
    time.sleep(interval)
