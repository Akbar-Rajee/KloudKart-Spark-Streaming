# Stage 4: proof of duplicate safety and crash recovery (2026-12-17, Spark 2 CPU / 4 GiB)

Each test: snapshot (`sql/snapshot.sql`), break something, recover, snapshot, then
`jobs/reconcile.py --all` (independent plain-Python re-read of every file vs the DB).

| Test | What was done | Expected | Result | Evidence |
|---|---|---|---|---|
| Graceful stop / restart | `touch logs/STOP_…`, `ops.sh start` | Clean exit; resume from checkpoint, no file re-read | Stopped in < 5 s; same query id, new run id; no batch re-run | `logs/`, ops output |
| Double start | `ops.sh start` twice | Second refused | "REFUSED: a streaming job is already running" | ops output |
| **Re-upload an afternoon** | `event_generator.py --replay ./landing --out ./landing` (50 files, new names, 3,843 valid rows) | Raw + scoreboard unchanged | **Raw 7,830 → 7,830; purchases 225 → 225; value GHS 479,207.33 → 479,207.33; scoreboard 6,624/981/225 unchanged**; duplicates_rejected +3,843; reconcile 7/7 PASS | `reupload_before.txt`, `reupload_after.txt`, `reupload_reconcile.json` |
| Out-of-order, very late | 30 never-seen files with events ~40 min to 25 h old, delivered in reverse order | Counted in original minutes; settled-minute changes logged | 2,155 events in their event-time minutes; 124 late-arrival cells logged (65 purchases); reconcile PASS | `ooo_*.txt`, `ooo_reconcile.json` |
| **Kill A: crash before COMMIT** | `FAULT_INJECT=before_commit:66` | Nothing from batch 66 in the DB; replay commits it once | No sentinel row, 0 events, 0 open transactions, snapshot identical; on restart batch 66 (same 3 files) committed 258 events once; reconcile PASS | `killA_*` |
| **Kill B: crash after COMMIT, before Spark's commit** | `FAULT_INJECT=after_commit:67` | Spark replays 67; sentinel skips it | Checkpoint had `offsets/67` without `commits/67`; restart logged `batch_skipped_already_committed` 67; snapshot identical; reconcile PASS | `killB_*` |
| **Kill C: `kill -9` during a live feed** | `ops.sh kill` at 11:51:52 while files arrived every 1.5 s | In-flight batch replayed; backlog caught up; exact counts | Batch 68 (2 files) was in `foreachBatch` (planned 11:51:42) and replayed with the identical file list, 205 events committed once; 23 outage files caught up in batch 69; reconcile 7/7 PASS over 211 files / 16,678 lines | `killC_*` |

Bug found and fixed during these tests: `ops.sh start` matched an older run's
`query_started` line and reported "started" before the job was ready. It now reads
only lines written after the start command.
