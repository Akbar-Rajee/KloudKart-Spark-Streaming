# Archiving switched on for the live job (2026-12-18)

Spark container 2 CPU / 4 GiB, PostgreSQL 16.16, host i7-10510U (4C/8T), 31 GB.

| File | What it shows |
|---|---|
| `01_start.txt` | `ops start` with `CLEAN_SOURCE=archive` and an empty `landing/`: 24 s (91 s with 744 files) |
| `02_feed.log` | 60 never-loaded files (`landing/_diag/flash`, index 274-333) fed every 3 s |
| `03_before_kill.txt` | mid-feed: 3 files waiting in `landing/`, 762 already archived |
| `04_kill.txt` | `ops kill` (kill -9) at 18:43:16 UTC: `offsets/30` written, `commits/30` not, so batch 30 was in flight |
| `05_restart.txt` | `ops start`: 22 s |
| `06_batch30.txt` | batch 30 replayed after the restart (18:44:08) |
| `07_folders.txt` | after the feed: 1 file in `landing/` (the newest, archived by a later batch), 799 archived: 740 + 60 = 800 |
| `08_reconcile.json` | `reconcile.py --all`: C1-C8 all pass, 77,361 events, 800 files, 0 archived-but-not-loaded, 8.6 s |
| `09_negative_tests.txt` | the checker must fail when it should: a file put in the archive but never loaded fails C8 (full and `--day`); a file in `landing/` never loaded fails C1-C4 and C6; with both removed it passes again |

Before the switch, the 740 files already in `landing/` were checked against `file_manifest` (all loaded)
and moved to `landing/_archive/opt/kloudkart/landing/`, the layout Spark uses.
