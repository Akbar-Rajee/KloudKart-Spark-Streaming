# Drill 2 rehearsal with archiving on (2026-12-18)

**Why.** Archiving (`CLEAN_SOURCE=archive`) was switched on for the live job on 18 December. A new job version now starts with almost nothing in `landing/`, so it can no longer rebuild the day by re-reading files. The runbook's section 6 was updated for this, but nobody had followed the new procedure yet. This rehearsal followed it step by step.

**Where.** A throwaway database `kloudkart_drill` (sql 001-003, then 004 during the drill), its own landing folder `landing/drill_rehearsal/`, and job names `drill_v1` and `drill_v2`. The live database and job were not touched. The database, folders and checkpoints were removed afterwards; the job logs are kept here. A feed (`tools/feed_from_folder.py`, one file every 3 s) ran from before the migration until after the cutover, as in the real drill.

Measured on the Spark container (2 CPU / 4 GiB) and PostgreSQL 16 under Docker Desktop on an i7-10510U (4 cores / 8 threads, 31 GB), Windows 11.

| Step (runbook section 6) | File | Result |
|---|---|---|
| set-up: v1 runs with archiving on, 20 files | `00_setup.txt`, `00_feed_v1.log` | started |
| 1. before numbers | `01_before.txt` | taken |
| 2. migration while v1 runs | `02_migrate.txt` | no `ERROR` |
| 3. stop v1 | `03_stop_v1.txt` | `stopped cleanly`; 1,781 raw events |
| 4. declare v2 active | `04_active.txt` | done; starting v1 by mistake was **refused** |
| 5. start v2 | `05_start_v2.txt` | `started: drill_v2` in 22 s. `landing/` held 15 files, against 23 archived: the last file v1 loaded (it stays until a later batch) and the files that arrived while no job ran |
| 6. rebuild v2's board | `06_rebuild.txt` | `mismatched_cells_must_be_0 = 0` |
| 7. switch the views | `07_cutover.txt` | no `ERROR` |
| 8. prove it | `08_reconcile.txt`, `08_reconcile.json` | `RECONCILIATION PASS`, all 8 checks: 60 files (58 archived, 0 archived before loading), 4,714 events, 53 quarantined, v2 board = raw |

v2's first batch read 22 files (the 15 waiting plus those that landed during its 22 s start-up); the events it re-read from v1's last file were rejected as duplicates.

**Finding.** The procedure is right as written. The day's history reached v2 through step 6, not through re-reading files. The one failure was in the rehearsal script itself, not the runbook (`05_note.txt`): it passed the command in the wrong place, so step 5 was run again by a corrected script; nothing had changed in between.
