# Postmortem: live scoreboard 5 minutes behind after the streaming job was killed mid-write

- **Incident:** Drill 1, "the job dies mid-batch". 2026-12-17, 14:39:44 – 14:45:49 UTC (Ghana time = UTC)
- **Status:** resolved; written the same day
- **Blameless:** this describes what the system allowed to happen and how it responded, not who did what. The kill was deliberate (a drill); everything after it is the system's and the runbook's real behaviour.
- **Machine:** streaming job container 2 CPU / 4 GiB; PostgreSQL 16; host i7-10510U, 31 GB, Windows 11 + Docker Desktop (WSL2)
- **Evidence:** `evidence/stage8/drill1_*` (all times below are copied from those files and from `logs/`)

## Summary
While new shop files were arriving, the streaming job was killed with `kill -9` six milliseconds after it had opened the database transaction for batch 129. The transaction rolled back as a whole, so no half-written data reached the analyst. The freshness alert was already firing: the job had been slow to pick up the first new files after an hour of idleness. On-call restarted the job using the runbook alone. The killed batch was replayed with exactly the same three files and written once, and the 77 files that arrived during the outage loaded in the next batch. The reconciliation passed. **Nothing was lost and nothing was counted twice.** The scoreboard was up to **5 min 12 s behind** for about 5 minutes.

## Impact on Nana's numbers
| | |
|---|---|
| What the analyst saw | Live scoreboard frozen at its 14:39 figures; no wrong numbers, only missing recent ones |
| How long | First late file landed 14:39:44; board current again at 14:45:06 (batch 130 committed); alert resolved 14:45:49 |
| Worst delay | **312 s** (file landed → queryable), against a 30 s promise |
| Data affected | 80 files, **5,566 events** (284 + 5,282) arrived late; purchases on the board went 1,793 → 1,955 once they loaded |
| Lost or double-counted | **None.** Raw events 59,163 → 64,729 = +5,566 exactly; scoreboard mismatches 0; reconciliation `RECONCILIATION PASS` over 624 files, 0 wrong source lines (`drill1_05_reconcile.txt`) |

## Timeline (UTC)
| Time | Event | Source |
|---|---|---|
| 13:21:01 | Last batch (128) before the drill; the job then idles, with no files arriving | `v_batch_latency` |
| 14:39:44 | New files start arriving, 1 every 3 s (80 in total, until 14:43:43) | `drill1_feed.log` |
| 14:39:57 | Monitor: lag 11.9 s, 4 files waiting | `drill1_06_alerts.txt` |
| 14:40:21 | Monitor: lag 35.0 s, first check over the 30 s threshold | same |
| 14:40:33 | Monitor: lag 46.4 s, second check over: alert condition met | same |
| **14:40:34** | **`[FIRING] Kloud Kart live numbers are 46s behind`** email sent to data on-call | `logs/freshness_monitor.log` |
| 14:40:34.648 | Job opens the database transaction for batch 129 (3 files: `events_800265…267`) | `drill1_02_kill.txt` (`pg_stat_activity`) |
| **14:40:34.654** | **Job killed (`kill -9`), 6 ms into the transaction.** Spark had recorded the batch's file list (`offsets/129`) but not its completion (`commits/` ends at 128) | `drill1_02_kill.txt` |
| 14:40:37 | Database session gone; batch 129 absent from `batch_log`: the transaction rolled back | same |
| 14:40:45 – 14:44:13 | Lag grows steadily, 59.6 → 267.7 s; files waiting 20 → 80 | `drill1_06_alerts.txt` |
| 14:42:06 | On-call follows runbook §5: `ops status` → `NOT RUNNING` | `drill1_03_recovery.txt` |
| 14:42:09 | Evidence log copied (`logs/incident_20261217_1442.log`); `ops start` | same |
| 14:42:31 | Job starts; checkpoint guard: checkpoint 128 = database 128, OK | `logs/shopper_events_v1.log` |
| 14:43:02 | Warm-up done (31.1 s) | same |
| 14:43:35 | `ops start` returns: listening again (86 s after the command) | `drill1_03_recovery.txt` |
| 14:44:20 | **Batch 129 replayed**: the same 3 files, 284 events inserted, 39 duplicate rows rejected; worst delay 275.8 s | `drill1_04_in_flight.txt` |
| 14:45:06 | Batch 130: the 77 outage files, 5,282 events inserted; worst delay 312.3 s. **Board current** | same |
| 14:45:49 | `[RESOLVED] … fresh again (was down 5m16s, worst 312s)` | `drill1_06_alerts.txt` |
| 14:47 | Reconciliation over all 624 files: `RECONCILIATION PASS` | `drill1_05_reconcile.txt` |

## Detection
- **The alert fired at 14:40:34, 50 seconds after the first late file landed.** That is the alert's design (two 10-second checks over 30 s; `docs/decisions/ADR-004-freshness-alert.md`), so the system was already behind *before* the kill.
- Because the alert was already open, the kill itself raised no new signal: the same alert simply kept climbing. The email's "Streaming job status" line still said `running`, because it repeats the job's own status file, which a killed job cannot update. **The alert could not tell "dead" from "slow"**; `ops status` could (`NOT RUNNING`).
- On-call acted 1 min 32 s after the alert. That is within the 15-minute response target, but in a real night shift it depends on someone reading the email.

## What was in flight when the job died, and what happened to it
- **In flight:** batch 129, the three oldest new files (`events_800265`, `800266`, `800267`). Spark had written down *which* files the batch would read (`checkpoints/…/offsets/129`) but not that it had finished (`commits/129` absent). In PostgreSQL, the batch's transaction was 6 ms old and had only started creating its staging tables.
- **What happened:** PostgreSQL rolled the open transaction back when the connection died, so no raw row, scoreboard change, manifest entry or batch record from it survived. On restart, Spark re-ran batch 129 with **exactly the same file list** (it reads `offsets/129` rather than re-listing the folder). The database had no record of batch 129, so it was written once (284 events). Had the kill landed *after* the commit, the batch ledger would have said "already committed" and the replay would have been skipped (tested in Stage 4, `evidence/stage4/SUMMARY.md`, kill B).

## Contributing factors
1. **Folder listing cost grows with every file kept in `landing/`.** Each trigger, the job re-lists the whole folder and checks each file's details. With 624 files that took 10–28 s per trigger. A probe in the container measured 2.2 s just to read the details of 624 files over the Windows-mounted folder, 3.6 ms per file (`drill1_08_listing_probe.txt`). So after an idle hour the first new files waited ~50 s **before** the kill. The load test had already shown the trend (`docs/reports/load_test_report.md`); this incident shows it at *today's* volume once a day's files pile up.
2. **Start-up takes 86 s**, not the ~30 s the runbook said: the JVM starts, a 31 s warm-up runs, and then a full folder listing. Every restart costs about a minute and a half of freshness.
3. **The status file outlives the job.** `ops status` printed the dead job's last status (`"state": "running"`) under the `NOT RUNNING` line, and the alert email quoted it too. An on-call engineer reading quickly could be misled.
4. **The alert has one signal (lag) for several causes**: idle-then-slow, dead and hung all look the same in the email.

## What went well
- **The one-transaction-per-batch design held**: no partial batch was ever visible, and the replay wrote the batch exactly once.
- **The checkpoint guard confirmed** that the checkpoint and database agreed before restarting (128 = 128).
- **The runbook worked word for word**: status, save evidence, start, check logs, reconcile. No code knowledge was needed.
- **Proof was one command**: the reconciliation re-read all 624 files independently and checked counts, totals, scoreboard, quarantine and the source line of every row.
- The outage backlog of 77 files cleared in a single 46-second batch.

## Follow-up actions
| # | Action | Owner | Due | Status |
|---|---|---|---|---|
| 1 | `ops status` labels a dead job's last status as `STALE` with its age | Pipeline owner | 2026-12-17 | **Done** (`jobs/ops.sh`) |
| 2 | Alert email shows the active job's heartbeat age and says "PROBABLY NOT RUNNING OR HUNG" when it is older than 30 s; follows the active version after a cutover | Pipeline owner | 2026-12-17 | **Done** (`jobs/freshness_monitor.py`) |
| 3 | Runbook: start-up took ~90 s (~25 s since archiving, 18 Dec); read `process:` first, not the status line | Pipeline owner | 2026-12-17 | **Done** (`docs/operations/runbook.md` §2, §5) |
| 4 | Stop the listing cost growing with the day: move ingestion to the lightweight design (ADR-005), or archive processed files, **before the first full trading day** (~28,800 files/day at today's rate) | Pipeline owner, with Nana's approval of the change window | before go-live | **Done 2026-12-18** (decision in `docs/decisions/ADR-005-is-spark-justified.md`): archiving tested (91 min at today's rate, 0 files over 30 s, `docs/reports/load_test_report.md`) and switched on in the live job (`evidence/stage8/archive_switch_2026-12-18/`). A full day is still untested |
| 5 | Page the on-call phone, not only email, when the alert is still firing after 15 minutes | On-call lead | next on-call review | Open |
| 6 | Cut the 31 s warm-up, or run it while the previous copy is still draining (blue/green start) | Pipeline owner | after action 4 | Open |
