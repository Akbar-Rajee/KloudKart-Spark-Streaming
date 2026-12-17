"""
feed_from_folder.py - replay already-generated files into landing/ at a steady
pace, as NEW deliveries (new names, atomic rename, fresh landing time).

Used by the recovery tests: it gives a live feed of events the database has
never seen, without re-running the generator (a re-run of the same cohort
re-emits the same event_ids, see docs/reports/data_findings.md section 3).

Usage: python tools/feed_from_folder.py <src folder> <first index> <count> [interval_s] [dst]
"""
import argparse
import datetime as dt
import shutil
import time
from pathlib import Path

ap = argparse.ArgumentParser(description="replay generated files into landing/ as new deliveries")
ap.add_argument("src", type=Path)
ap.add_argument("first", type=int, help="index of the first file in the sorted source folder")
ap.add_argument("count", type=int)
ap.add_argument("interval", type=float, nargs="?", default=3.0, help="seconds between files (default 3, the shop's pace)")
ap.add_argument("dst", type=Path, nargs="?", default=Path("landing"))
args = ap.parse_args()
src, first, count, interval, dst = args.src, args.first, args.count, args.interval, args.dst
files = sorted(src.glob("events_*.csv"))[first:first + count]
for i, f in enumerate(files):
    now = dt.datetime.now(dt.timezone.utc)
    name = f"events_{800000 + first + i:06d}_{now:%Y%m%dT%H%M%S}.csv"
    tmp = dst / f".{name}.partial"
    shutil.copyfile(f, tmp)
    tmp.rename(dst / name)
    print(f"{now:%H:%M:%S} {f.name} -> {name}", flush=True)
    time.sleep(interval)
