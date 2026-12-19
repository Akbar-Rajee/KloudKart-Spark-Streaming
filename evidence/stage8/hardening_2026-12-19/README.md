# Hardening validation, 19 December 2026

Code from the robustness and efficiency review of 18 December (`jobs/common/rules.py`,
`pg_sink.py`, `stream_events.py`, `reconcile.py`, `ops.sh`, `sql/007_hardening.sql`),
tested before it went live and then run on the real feed.

Measured on: Spark container 2 CPU / 4 GiB (Spark 4.1.3, `local[*]`), PostgreSQL 16.16;
host Intel i7-10510U (4 cores, 8 threads), 31 GB RAM, Windows 11 + Docker Desktop.

| Check | Result | File |
|---|---|---|
| Unit tests (rules, Python parser, restart policy) | 15/15 pass | `unit_tests.txt` |
| Spark parser vs Python parser, line for line (crafted edge cases + 300 real files) | 0 differences on 27,919 lines; Python SHA-256 = Spark `sha2` on every line; a file with no final newline flagged | `spark_parity.txt` |
| Writer on a scratch database (`kloudkart_hardening_test`, dropped afterwards) | 8/8 pass: staging reuse, replay skipped, NUL line quarantined, new reasons, inactive version refused, version switch waits, refused value rolls back the whole batch, killed connection retried | `db_integration.txt` |
| `sql/007_hardening.sql` on the live database | applied; quarantine reasons and BRIN indexes in place; 0 rows changed | (below) |
| Smoke test, both alert services | passed; `freshness-monitor` and `checkout-watch` report `healthy` | |
| Live run: shipped generator, 15 min, job `shopper_events_v2` | 177 batches, 300 files, 0 failures, 0 restarts, 0 partial files; stopped cleanly | |
| Freshness, slowest file per batch | median 7.2 s, p95 10.2 s, worst 13.5 s (promise: 30 s) | |
| Reconciliation, `--all`, `--day 2026-12-18`, `--day 2026-12-19` | all pass (C1-C8), exit code 0 | `reconcile_all_and_days.txt` |

**The live run was also a re-upload test.** The generator replays the same Cohort_1
event ids on every run, so all 24,170 valid rows of the feed were already loaded. Every
one was recognised as a duplicate: 0 inserted, raw events stayed at 77,361 and the
scoreboard did not move. Of the 238 bad lines, 155 were new to the quarantine and 83
were already there (same line, same hash). Quarantine before: 856 rows; after: 1,011
(invalid_quantity 515, truncated_row 253, invalid_event_time 243). **No row was deleted**
from any table.
