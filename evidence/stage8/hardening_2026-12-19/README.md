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

## Final read-through (19 December, 02:00-02:20 UTC)

The hygiene checklist's last checks, on a fresh clone of the pushed repository
(`a9c3216`) in a separate folder, with its own containers and volumes (the live
database was never touched):

| Check | Result |
|---|---|
| Follow the README exactly, using only `.env.example` (a generated test password) | image built, schema and seed applied (`sql/001`-`007`, exit 0), smoke test passed, alerts `healthy`, job started on v1 as the README says; after a 3-minute feed: `process : running`, `RECONCILIATION PASS` (60 files, 4,714 events) |
| Kill the job mid-feed (`ops.sh kill`, i.e. `kill -9`), then `ops.sh start` | killed at 6,191 events; restart guard ok (checkpoint and database both at batch 48); after the feed: 8,366 expected = 8,366 raw = 8,366 on the scoreboard, `RECONCILIATION PASS` |
| Break source columns: a file with a NUL byte, a short row, a quantity `two` and a quantity `999999` | every line quarantined with its reason (`contains_nul`, `truncated_row`, `invalid_quantity`, `implausible_quantity`), none loaded, 0 job failures, `RECONCILIATION PASS` |

One note: the compose file's database has a fixed container name
(`kloudkart_analytics`, as supplied), so a second copy of the lab cannot start
on the same machine while the first copy's container exists. The test used a
one-off override for that name only; the supplied name is kept.
