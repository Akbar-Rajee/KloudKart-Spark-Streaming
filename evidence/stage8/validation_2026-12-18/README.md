# Validation run, 2026-12-18 (evening)

Read-only checks on the live database, after the day's changes. Nothing was deleted or changed.
Spark container 2 CPU / 4 GiB, PostgreSQL 16.16, host i7-10510U (4 cores / 8 threads, 31 GB), Windows 11 + Docker Desktop. Other programs were running, so the timings are slower than on a quiet host.

| Check | Result | File |
|---|---|---|
| Smoke test (Spark, JDBC, psycopg) | `SMOKE TEST PASSED` | `smoke_test.txt` |
| `reconcile.py --all` | all 8 checks pass: 800 files, 77,361 events, 856 quarantined lines, 23.6 s | `reconcile_all.json` |
| `reconcile.py --all --day 2026-12-17` | all pass: 740 files, 67,746 events, 760 quarantined, 9.7 s | `reconcile_allday20261217.json` |
| `reconcile.py --all --day 2026-12-18` | all pass: 60 files, 9,625 events, 96 quarantined, 1.3 s | `reconcile_allday20261218.json` |
| Every line read is accounted for | per job version: lines read = kept + duplicates refused + quarantined, **0 unexplained** (v1: 75,314 = 66,282 + 8,265 + 767; v2: 96,058 = 11,079 + 83,992 + 987) | `row_accounting.txt` |
| Bad rows kept, not deleted | 856 rows in `quarantine_events`, each with its reason and raw line (0 missing a reason, 0 missing the raw line): 411 invalid quantity, 243 invalid event time, 202 truncated | `row_accounting.txt`, `quarantine_by_reason.txt` |

Why the batch log counts 1,754 quarantined lines but the table holds 856: the table is keyed by the line's hash, so a bad line read again (v2 re-read the day's files in Drill 2) is stored once. C2 proves the table holds exactly the distinct bad lines in the files.
