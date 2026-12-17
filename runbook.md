# Runbook: Kloud Kart live shopper events

For whoever is on call for the live scoreboard. Every command here was run from a fresh PowerShell window on 2026-12-17 (see "Tested").
You need no password: the database password lives only in `.env` (never in Git, never typed in a command), and the containers read it from there.

## 0. What runs, and the one promise
| Piece | Where | What it does |
|---|---|---|
| Shop export | writes `landing/events_*.csv` (one file every ~3 s) | the input; outside our control |
| **Streaming job** | inside container `spark`, started by `ops.sh` | reads new files every 5 s, writes PostgreSQL in one transaction per batch |
| PostgreSQL | container `db` | raw events `kloudkart.shopper_events`, scoreboard `kloudkart.scoreboard_minute`, analyst views `v_scoreboard_minute`, `v_scoreboard_today` |
| Freshness monitor | container `freshness-monitor` | emails `data-oncall@` when data is > 30 s behind |
| Mailpit | container `mailpit`, http://localhost:8025 | the inbox the alerts arrive in (lab stand-in for company mail) |

**The promise:** an event is queryable within **30 s** of its file landing (healthy p95 7.5 s; `latency_report.md`).
**The safety net:** every write is duplicate-proof. Re-reading a file, replaying a batch or restarting at any moment cannot double-count (proven: `evidence/stage4/SUMMARY.md`). **So when in doubt, restarting the job is safe.**

## 1. How to type the commands
- Open PowerShell **in the repo folder** (`cd C:\Users\<you>\Desktop\KloudKart-Spark-Streaming`). All commands below are PowerShell.
- Shorthand used below: `ops <cmd>` means
  ```powershell
  docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh <cmd>
  ```
- Git Bash users: put `MSYS_NO_PATHCONV=1 ` in front of any `docker compose exec` that contains a `/opt/...` path, or Git Bash rewrites it into `C:/Program Files/Git/opt/...` and the command fails. To feed a `.sql` file, Git Bash uses `< file.sql`; PowerShell uses `Get-Content file.sql | ...`.

## 2. Start and stop
**Start everything** (after a reboot):
```powershell
docker compose up -d db spark
docker compose --profile alerts up -d mailpit freshness-monitor
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh start
```
`start` returns after ~30 s with `started: shopper_events_v1 (pid N)`. It waits until the job is really listening, after a ~13 s warm-up that makes the first batch fast. It **refuses** if a copy is already running (two copies would fight over one checkpoint) and refuses if the checkpoint and database disagree (section 7).

**Stop the job gracefully** (finishes the batch in flight, < 10 s):
```powershell
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh stop
```
**Hard kill** (only if `stop` says "still running after 120 s", or for Drill 1): `ops kill`. Also safe; the batch in flight is redone on start.

**Stop everything:** `ops stop`, then `docker compose --profile alerts stop`. Use `stop`, not `down -v`: **`-v` deletes the database volume.**

## 3. Is it healthy?
```powershell
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh status
Get-Content logs\freshness_monitor.log -Tail 3
```
| Check | Healthy | Stuck / broken |
|---|---|---|
| `process :` | `running (pid N)` | `NOT RUNNING` |
| `status :` `heartbeat_utc` | within the last ~10 s | older: the job hangs (process up, loop stuck) |
| `status :` `restarts` | 0 | climbing: it keeps crashing and auto-restarting (gives up after 20 in 10 min) |
| `database: last batch … (N s ago)` | a few seconds while files arrive | minutes while files arrive |
| `its worst file latency` | < 30 s (typically 3–10 s) | > 30 s |
| monitor log `"state"` / `"lag_s"` | `OK`, lag < 30 | `FIRING`, lag growing, `files_waiting` growing |

No files arriving (quiet night, export stopped) looks like "last batch long ago" with `files_waiting: 0`. That is **not** a pipeline fault, but if it happens during opening hours, ask the shop whether the export is running (the monitor cannot detect this; ADR-005).

**Recent batches**:
```powershell
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh logs 10
docker compose exec -T db psql -U kloudkart -d kloudkart -c "select batch_id, committed_at, files, inserted, duplicates, quarantined, worst_file_latency_s from kloudkart.v_batch_latency order by batch_id desc limit 5"
```

## 4. Alert: `[FIRING] Kloud Kart live numbers are N s behind`
Who: data on-call. Target: act within 15 minutes (a `[STILL FIRING]` reminder comes every 15 minutes).
1. `ops status`.
2. **`NOT RUNNING`** → `ops start`. Wait for `RESOLVED` (normally 1–2 minutes: start-up ~30 s, then the backlog drains). If `start` prints `REFUSED by the checkpoint guard` → section 7. If it prints `FAILED` → read the lines it shows, then section 9 (database) or escalate.
3. **Running but no new batch, heartbeat old** → the job hangs: `ops stop`; if that does not finish in 120 s, `ops kill`; then `ops start`.
4. **Running, committing, latency high** → a backlog is draining (after an outage or a big re-upload). Watch `lag_s` fall in the monitor log. If it is not falling after 10 minutes, volume may be above tested capacity: escalate.
5. **`last_commit_utc: database unreachable`** in the email → section 9.
6. Tell Nana's analyst, in plain words: "the live board is about N minutes behind; it will catch up by itself, nothing is lost; I will tell you when it is current."
7. After `RESOLVED`: run the reconciler (section 8) and note the incident (time down, cause) for the weekly review.

## 5. Drill 1: the job was killed in the middle of a batch
What happened: the process died (kill -9, out of memory, machine reboot) while a batch was being written.
What you need to know: the batch's database transaction was either **committed whole** or **rolled back whole**; there is no half-written state. On start, Spark replays the unfinished batch: if the database already has it, the job logs `batch_skipped_already_committed` and moves on; if not, it writes it once.
1. `ops status`: expect `NOT RUNNING`.
2. Save the evidence before touching anything:
   ```powershell
   Copy-Item logs\shopper_events_v1.log "logs\incident_$(Get-Date -Format yyyyMMdd_HHmm).log"
   ```
3. `ops start`. **Do not delete or edit the checkpoint folder.** It is what tells Spark which files are done.
4. `ops logs 10`: expect the next batch to commit (or `batch_skipped_already_committed` for the replayed one), then normal batches.
5. Prove nothing was lost or doubled (section 8). Expect `ALL PASS`.
6. Wait for the `RESOLVED` email. Write the postmortem (template: `postmortem.md`).

Measured: kill → restart → first commit in ~40 s; 23 files that landed during the outage were caught up in one 3 s batch (`evidence/stage4/`).

## 6. Drill 2: a change that breaks the checkpoint
**Know which changes break it.** Spark's checkpoint stores *which files were read* (and, for Spark-side aggregations, their running state).
| Change | Breaks the checkpoint? | What to do |
|---|---|---|
| Parsing, cleaning, quarantine rules, the SQL that writes the scoreboard (all inside `foreachBatch`) | No | `ops stop`, deploy, `ops start`. If the change alters what past numbers *mean*, also rebuild the scoreboard (section 8) |
| A different source (folder → Kafka), a different landing path or file pattern | **Yes** | procedure below |
| Adding or changing a **Spark-side** aggregation (groupBy/window, watermark, dropDuplicates; new keys, new window size) | **Yes**: Spark refuses to start with a state-schema error, or worse, silently mixes old and new state | procedure below |

**Procedure: deploy as a new query version (v1 → v2). Never delete v1's checkpoint to "make it start".**
1. Write down the before numbers:
   ```powershell
   Get-Content sql\snapshot.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -x
   ```
2. If the scoreboard's shape changes (new column, new grain), create the new table/columns with a migration in `sql/` first (idempotent, like `001_schema.sql`).
3. `ops stop` (v1).
4. Deploy the new code. Start it under a **new name** (a new name = a new, empty checkpoint folder and its own duplicate-guard records):
   ```powershell
   docker compose exec -T -e QUERY_NAME=shopper_events_v2 spark bash /opt/kloudkart/jobs/ops.sh start
   ```
   From now on, pass `-e QUERY_NAME=shopper_events_v2` to every `ops` command (and set it as the default in `ops.sh` when the change is accepted).
5. What happens next: v2 re-reads **every file still in `landing/`**. Events already loaded are rejected as duplicates (they do not touch the scoreboard); only new events are added. Expect a catch-up of up to a minute or two per few thousand files. **The freshness alert may fire during the catch-up**: warn the analyst first.
6. If the change altered how the scoreboard is computed, rebuild it from the raw events so old minutes use the new logic too (section 8, rebuild).
7. Verify: `reconcile.py --all` (section 8) passes; snapshot totals match step 1 plus whatever arrived since.
8. **Rollback**: `ops stop` (with `-e QUERY_NAME=shopper_events_v2`), redeploy the old code, `ops start` (v1's checkpoint is untouched, so it resumes where it stopped), then rebuild the scoreboard (section 8): files loaded by v2 are in the raw table, and the rebuild makes the board agree with them.
9. Keep v1's checkpoint folder for **7 days** after v2 is accepted (it is the rollback). Then move it out of `checkpoints/` into an archive; do not reuse the name `shopper_events_v1`.

## 7. Checkpoint: deleted, lost or out of step
The checkpoint is `checkpoints/<QUERY_NAME>/`. It must stay in step with the database's batch records (`kloudkart.batch_log`). On every start, the job checks this and **refuses to start** if they disagree, because starting would silently lose data (new files would be skipped as "already done").

**You may delete or move a checkpoint only when:** the job is stopped, **and** you will never start that `QUERY_NAME` again (e.g. retiring v1 after section 6, step 9). Prefer moving to deleting.

**Never:** delete it while the job runs; delete it to "fix" a crash (a crash never needs that, see Drill 1); delete it and start again with the same name (the guard will refuse); copy one in from an old backup.

**`ops start` says `REFUSED by the checkpoint guard`:**
| Message | Meaning | Fix |
|---|---|---|
| `checkpoint … is empty but the database already has batches 0..N` | someone deleted or moved the checkpoint | Find out who and why. If the folder can be put back **exactly**, put it back and start. Otherwise start as a new version: `-e QUERY_NAME=shopper_events_v1b` (section 6, steps 4–7). Safe: it re-reads `landing/` and duplicates are rejected |
| `checkpoint is N batches behind the database` | an old copy of the checkpoint was restored | Same: start as a new version |
| `database is N batches behind the checkpoint` | the database was restored from a backup | Start as a new version: it re-reads `landing/` and refills the gap. Then rebuild the scoreboard (section 8) |

A new version can only re-read files that are still in `landing/`. Do not clean that folder without archiving it.
`CHECKPOINT_GUARD=off` exists to override the guard. Do not use it unless the data owner has agreed to the data loss it can cause; starting a new version is always the better fix.

## 8. Are the numbers right? Reconcile; rebuild the scoreboard
**Reconcile.** An independent program re-reads every file in `landing/` and compares it with the database (7 checks). Takes ~30 s.
```powershell
docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all
```
Look for the line `RECONCILIATION PASS` (the JSON details follow it; any failed check is named there). `--all` first waits (up to 90 s) for the job to load every file on disk; if C6 fails with "has not loaded every file", the job is behind, not losing data: wait and re-run. While files are still arriving, drop `--all` (it then judges only files the job has already read). For a new version, add `--query shopper_events_v2`.

**Scoreboard wrong** (reconcile check C5 fails, or the next query returns rows):
```powershell
docker compose exec -T db psql -U kloudkart -d kloudkart -c "select count(*) from kloudkart.v_scoreboard_mismatch"
```
Rebuild it from the raw events (one transaction, safe while the job runs, a few seconds):
```powershell
Get-Content sql\rebuild_scoreboard.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
```
It prints before/after totals and `mismatched_cells_must_be_0 = 0`. Tested on a deliberately corrupted cell during a live feed (`evidence/stage6/rebuild_test.txt`).

## 9. Database down or full
- `docker compose ps db`: not `healthy` → `docker compose up -d db`, wait for healthy, then `ops status`. The job retries database errors 5 times per batch, then crashes and auto-restarts; once the database is back, it catches up by itself. If it gave up (`giving_up` in `ops logs`), `ops start`.
- Disk full → free space (old files in `logs/`, archived landing files), never inside `checkpoints/` or the database volume.

## 10. Things that look scary and are fine
| You see | It is |
|---|---|
| The shop re-uploaded an afternoon of files | Fine. Every event is rejected as a duplicate; `duplicates` rises in `batch_log`, the board does not move (tested: 50 files, 3,843 rows, totals identical) |
| Events from hours ago arrive | Fine. Counted in the minute they happened. Changes to minutes older than 30 min are logged in `kloudkart.scoreboard_late_arrivals` |
| `quarantined` > 0 | Fine. Broken rows (cut-off lines, impossible dates, bad quantities) are kept in `kloudkart.quarantine_events` with a reason, not loaded |
| `WARN FileStreamSink: Assume no metadata directory` in the stdout log | Harmless Spark notice about the glob path |
| `batch_skipped_already_committed` | The duplicate guard working after a crash |

## 11. Where things are
| What | Where |
|---|---|
| Job log (JSON, one line per batch) | `logs\shopper_events_v1.log`; raw Spark output `logs\shopper_events_v1.stdout` |
| Job heartbeat | `logs\status_shopper_events_v1.json` |
| Alert log / alert state | `logs\freshness_monitor.log`, `logs\alert_state.json` |
| Alerts inbox | http://localhost:8025 |
| Why things are built this way | `decisions/ADR-*.md` |
| Escalate to | data engineering lead (owner of this pipeline); for the shop export, the e-commerce platform owner |

## Tested
Followed cold from a new PowerShell window on 2026-12-17: sections 2, 3, 5 (status/start/logs/reconcile), 7 (both guard refusals, `evidence/stage6/checkpoint_guard_tests.txt`), 8 (reconcile, mismatch check, rebuild). Log: `evidence/stage6/runbook_cold_run.txt`. Section 6 is exercised in full in Drill 2 (Stage 8).
