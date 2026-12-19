# Stage 8 evidence: incident drills

Run 2026-12-17 on the live pipeline with a live feed. Machine: streaming container 2 CPU / 4 GiB; PostgreSQL 16; host i7-10510U, 31 GB, Windows 11 + Docker Desktop.

## Drill 1: the job dies mid-batch (postmortem: `docs/operations/postmortem.md`)
| Step | Result | File |
|---|---|---|
| State before | job running (v1), 59,163 events, 544 files, scoreboard mismatches 0 | `drill1_00_initial_state.txt`, `drill1_01_snapshot_before.txt` |
| Failure | live feed of 80 new files; `kill -9` at 14:40:34.654, **6 ms after batch 129 opened its database transaction** | `drill1_02_kill.txt` |
| In flight | batch 129 = 3 files (`events_800265…267`); Spark had planned it (`offsets/129`) but not finished it (`commits/` ends at 128); the transaction rolled back (batch 129 absent from `batch_log`) | `drill1_02_kill.txt`, `drill1_04_in_flight.txt` |
| Recovery | runbook §5 followed word for word in PowerShell: status → save log → `ops start` (86 s) → logs | `drill1_03_recovery.txt` |
| Replay | batch 129 re-run with the same 3 files, written once (284 inserted); 77 outage files in batch 130 (5,282 inserted) | `drill1_04_in_flight.txt` |
| Proof | `RECONCILIATION PASS`: 624 files, 64,729 events = 59,163 + 5,566; 0 wrong source lines; scoreboard mismatches 0 | `drill1_05_reconcile.txt`, `drill1_07_snapshot_after.txt` |
| Alert | FIRING 14:40:34 → RESOLVED 14:45:49 ("down 5m16s, worst 312s") | `drill1_06_alerts.txt` |
| Root of the slowness | listing 624 files: 10–28 s per trigger; 3.6 ms per file just to read file details over the mounted folder | `drill1_08_listing_probe.txt` |

## Drill 2: a change the checkpoint can't absorb

**What this rehearsal can and cannot show.** This job keeps no aggregation state inside Spark: the counts live in PostgreSQL (ADR-002), so Spark's own checkpoint would not have broken on this change. It was shipped exactly as a state-breaking change must be (new version, new checkpoint, history rebuilt from the raw events, switch-over proved), because the instructor's change on the day will need that procedure, and the active-version guard makes it the only way to change the scoreboard. A change that breaks Spark state has not been seen yet.
**The change:** unique shoppers and unique buyers per category per minute. Distinct counts can't be added batch by batch, so the job needs new state (shoppers already counted per minute) and the history must be rebuilt from the raw events. **Shipped as a new version** `shopper_events_v2` (new checkpoint) with scoreboard v2 (`sql/004_scoreboard_v2.sql`, `jobs/common/pg_sink.py` `_SCOREBOARD_V2`).

| Step | Result | File |
|---|---|---|
| Tested first | on a scratch database: incremental distinct counts = full recount over 360 files; rebuild = live writer; a re-upload changes nothing (0 inserted, 7,376 duplicates) | `drill2_00_pretest.txt` |
| Attempt 1 (failed) | `ops.sh` had Windows line endings, so stop/start failed and the script carried on: views switched to a v2 board missing 1,331 events for ~3 min (14:58:16 to 15:01); nothing lost | `drill2_attempt1_failed/README.md` |
| Before | 66,282 events; v1 board 55,408 views, 8,862 carts, 2,012 purchases | `drill2_01_before.txt`, `drill2_03_v1_stopped.txt` |
| Old checkpoint | v1 stopped cleanly at batch 135; checkpoint untouched (kept 7 days for rollback) | `drill2_03_v1_stopped.txt` |
| One writer | v2 declared active; **a plain `ops start` of v1 was refused** (exit 3, "the database says shopper_events_v2 … is the active version") | `drill2_04_active_version_guard.txt` |
| History | v2 started (empty checkpoint), re-read all 686 files: 80,751 duplicates rejected, **0 inserted**; board rebuilt from raw (mismatch 0); analyst views switched in one transaction | `drill2_05_start_rebuild_cutover.txt`, `drill2_09_switchover_proof.txt` |
| Proof | `RECONCILIATION PASS` on v2 (686 files); then 20 new files through v2: PASS again (706 files, 67,746 events) | `drill2_06_reconcile_v2.txt`, `drill2_08_reconcile_after_new_events.txt` |
| Nothing doubled, nothing skipped | raw now 67,746 = 66,282 at v1 stop + 1,464 inserted by v2 (**unexplained 0**); v2 board = v1 board at stop + v2 inserts (views 55,408 + 1,187 = 56,595; carts 8,862 + 226 = 9,088; purchases 2,012 + 51 = 2,063); all 46 files that landed during the switch loaded | `drill2_09_switchover_proof.txt` |
| Freshness cost | no job ran from 15:02:16 to v2's first commit at 15:04:11: files landed then waited up to 159 s; normal again by 15:12 (18–31 s, listing-bound) | `drill2_09_switchover_proof.txt` |

## Drill 2 again, with archiving on (2026-12-18)
Archiving means a new version can no longer get the day back by re-reading `landing/`, so the runbook's section 6 was followed again, on a test database with a feed running throughout (`drill2_archive_rehearsal_2026-12-18/`). Every step worked as written: starting v1 by mistake was refused, v2 started in 22 s and its first batch read only 22 files (15 waiting plus 7 that landed during start-up), the board rebuild gave its history (mismatch 0), and `RECONCILIATION PASS` held on all 8 checks (60 files, 58 archived, 4,714 events). The same day, `reconcile.py` gained `--day` (one day's files instead of the whole archive) and was shown to fail on a file archived or delivered but never loaded (`archive_switch_2026-12-18/09_negative_tests.txt`).

## Drill 2 with Spark-side state (2026-12-19)
Both earlier Drill 2 rehearsals changed only the database side. This one tests what the runbook says about adding or changing Spark-side state (`withWatermark` + `dropDuplicates`) on an existing checkpoint, on throwaway folders (`drill2_stateful_2026-12-19/`). Spark 4.1.3 refused loudly every time, on the first batch: adding the operator gave `CANNOT_LOAD_STATE_STORE`, changing its key gave `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` (on a checkpoint with no state and on one with working state). The runbook's fix, the same code under a new name, ran and dropped exactly the 92 re-uploaded rows. The runbook now records this and forbids the `stateSchemaCheck=false` override Spark's message suggests.

## Validation on the live data (2026-12-18, evening)
Read-only: smoke test passed; `reconcile.py --all` and `--day` for both days pass all 8 checks; every line read is accounted for (kept + duplicates refused + quarantined, 0 unexplained per job version); all 856 bad lines are in `quarantine_events` with their reason and raw text. `validation_2026-12-18/`.

## Hardening, tested and run live (2026-12-19)
The code from the 18 December robustness review was tested before going live: 15/15 unit tests, the Spark and Python parsers agreeing on all 27,919 lines compared, and 8/8 writer checks on a scratch database (a killed connection, a refused value, a version switch mid-batch). Then the job ran on the shipped feed for 15 minutes: 177 batches, 0 failures, freshness p95 10.2 s (worst 13.5 s). The feed replayed already-loaded events, so it was also a re-upload test: 24,170 rows refused as duplicates, 0 inserted, totals unchanged; the quarantine grew from 856 to 1,011 rows and lost none. Reconciliation passed for the whole archive and for each day. `hardening_2026-12-19/`.

## Fixes made because of the drills
| Gap found | Fix | Where |
|---|---|---|
| `ops status` showed a dead job's status as `"state": "running"` | labelled `LAST status … STALE` with its age | `jobs/ops.sh` |
| Alert email could not tell dead from slow, and read a hard-coded v1 status file | shows the active job's heartbeat age; "PROBABLY NOT RUNNING OR HUNG" after 30 s | `jobs/freshness_monitor.py`, `monitor_job_state_test.txt` |
| A new version re-reading old files would look like hours of delay | latency measured on files new to the database only | `jobs/common/pg_sink.py` |
| After a cutover, a plain `ops start` would start the old version | `active_version` table + guard in the job; `ops` and `reconcile` follow the active version by default | `sql/004_scoreboard_v2.sql`, `jobs/stream_events.py`, `jobs/ops.sh`, `jobs/reconcile.py` |
| A view can't lose columns, so re-running `003_views.sql` couldn't roll back | drop-and-create in one transaction | `sql/003_views.sql` |
| Runbook said start-up takes ~30 s; it took ~90 s (~25 s since archiving, 18 Dec) | runbook §2, §5, §6 rewritten from the drills | `docs/operations/runbook.md` |

**Later (2026-12-18):** archiving was switched on for the live job; start-up fell to ~25 s, and a kill mid-batch with archiving on reconciled exactly, including the new check C8 (`archive_switch_2026-12-18/README.md`).
