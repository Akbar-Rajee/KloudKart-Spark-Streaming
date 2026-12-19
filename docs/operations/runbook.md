# Runbook: Kloud Kart live shopper events

For whoever is on call for the live scoreboard. Every command here was run from a fresh PowerShell window on 2026-12-17 (see "Tested"); the archiving steps, the one-day check (section 8) and the archive rehearsal of section 6 were added and tested on 2026-12-18.
You need no password: the database password lives only in `.env` (never in Git, never typed in a command), and the containers read it from there.

## 0. What runs, and the one promise
| Piece | Where | What it does |
|---|---|---|
| Shop export | writes `landing/events_*.csv` (one file every ~3 s) | the input; outside our control |
| **Streaming job** | inside container `spark`, started by `ops.sh` | reads new files every 5 s, writes PostgreSQL in one transaction per batch, then moves each loaded file to `landing\_archive\` (`CLEAN_SOURCE=archive`, on since 2026-12-18) |
| PostgreSQL | container `db` | raw events `kloudkart.shopper_events`, scoreboard `kloudkart.scoreboard_minute_v2` (v2 is the active version since Drill 2; v1's `scoreboard_minute` is kept for rollback), analyst views `v_scoreboard_minute`, `v_scoreboard_today` |
| Freshness monitor | container `freshness-monitor` | emails `data-oncall@` when data is > 30 s behind |
| Mailpit | container `mailpit`, http://localhost:8025 | the inbox the alerts arrive in (lab stand-in for company mail) |

**The promise:** an event is queryable within **30 s** of its file landing (healthy p95 7.5 s; `docs/reports/latency_report.md`). Every timing in this runbook was measured with the Spark container at 2 CPU / 4 GiB, PostgreSQL 16.16, on an i7-10510U (4C/8T, 31 GB) host. Before archiving, it slowed as the day's folder grew; with archiving on it held 30 s for a 91-minute test at today's rate (p95 12.4 s). A full trading day is untested (README, known limitations).
**Archiving:** once a batch has committed, the job moves its files from `landing\` to `landing\_archive\opt\kloudkart\landing\`, so the folder it lists every 5 s stays small all day. `landing\` normally holds only the newest file or two. The archive is the record of every delivery. **Keeping it:** a day's archived files stay as they are until that day has passed `reconcile.py --all --day <date>` and the analyst has signed off the day's numbers (at least 7 days, the same as an old checkpoint). After that they may be zipped and moved off the machine, never deleted unread; the database keeps each event's file name and line, so any number can still be traced. Tested: 91 min at today's rate, 1,800 files, none over 30 s; a kill mid-batch with archiving on reconciled exactly (`evidence/stage8/archive_switch_2026-12-18/`). To turn it off: `ops stop`, set `CLEAN_SOURCE=off` in `.env`, `docker compose up -d spark` (this recreates the container), then `ops start`. Expect start-up of 86-91 s again once `landing\` fills up.

**The safety net:** every write is duplicate-proof. Re-reading a file, replaying a batch or restarting at any moment cannot double-count (proven: `evidence/stage4/SUMMARY.md`). **So when in doubt, restarting the job is safe.**

## 1. How to type the commands
- Open PowerShell **in the repo folder** (`cd C:\Users\<you>\Desktop\KloudKart-Spark-Streaming`). All commands below are PowerShell.
- Shorthand used below: `ops <cmd>` means
  ```powershell
  docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh <cmd>
  ```
- `ops` always acts on the **active version** recorded in the database (after Drill 2: `shopper_events_v2`). You never need `-e QUERY_NAME=...` for normal work.
- Git Bash users: put `MSYS_NO_PATHCONV=1 ` in front of any `docker compose exec` that contains a `/opt/...` path, or Git Bash rewrites it into `C:/Program Files/Git/opt/...` and the command fails. To feed a `.sql` file, Git Bash uses `< file.sql`; PowerShell uses `Get-Content file.sql | ...`.

## 2. Start and stop
**Start everything** (after a reboot, or after Docker Desktop was closed or restarted: nothing comes back on its own, and the freshness alert is down too, so check `docker compose ps` whenever you sit down at the machine):
```powershell
docker compose up -d db spark
docker compose --profile alerts up -d mailpit freshness-monitor checkout-watch
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh start
```
`start` returns after **about 25 s** with `started: <version> (pid N)` (22-24 s on 2026-12-18 with archiving on, so `landing/` held only a few files). Without archiving it took 86-91 s, most of it a first listing of a full folder (744 files on 2026-12-18). `start` waits up to 300 s (`START_WAIT_S` changes it). It waits until the job is really listening. It **refuses** if a copy is already running (two copies would fight over one checkpoint) and refuses if the checkpoint and database disagree (section 7).

**If `up` fails with `Bind for 127.0.0.1:4040 failed: port is already allocated`:** another Spark container holds the Spark UI port, usually the batch lab's (Lab 5A uses 4040 too). Stop that one (`docker compose stop` in its folder), or set `SPARK_UI_PORT=4042` in this `.env`. Then recreate the container, because a half-started one cannot resolve its own name (`UnknownHostException` in `logs\<query name>.stdout`): `docker compose up -d --force-recreate spark`. State lives in the project folder (checkpoints, landing, logs), so recreating loses nothing. Seen on 2026-12-18; `evidence/stage8/ops_start_wait_2026-12-18.txt`.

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
| `status :` `restarts` | 0 | climbing: it keeps crashing and auto-restarting (gives up after 6 failures in a row with no batch committed, or 10 in 10 min; section 8b) |
| `database: last batch … (N s ago)` | a few seconds while files arrive | minutes while files arrive |
| `its worst file latency` | < 30 s (typically 3–10 s) | > 30 s |
| monitor log `"state"` / `"lag_s"` | `OK`, lag < 30 | `FIRING`, lag growing, `files_waiting` growing |

No files arriving (quiet night, export stopped) looks like "last batch long ago" with `files_waiting: 0`. That is **not** a pipeline fault, but if it happens during opening hours, ask the shop whether the export is running (the monitor cannot detect this; ADR-004).

**Recent batches**:
```powershell
docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh logs 10
docker compose exec -T db psql -U kloudkart -d kloudkart -c "select batch_id, committed_at, files, inserted, duplicates, quarantined, worst_file_latency_s from kloudkart.v_batch_latency order by batch_id desc limit 5"
```

## 4. Alert: `[FIRING] Kloud Kart live numbers are N s behind`
Who: data on-call. Target: act within 15 minutes (a `[STILL FIRING]` reminder comes every 15 minutes).
1. `ops status`.
2. **`NOT RUNNING`** → `ops start`. Wait for `RESOLVED` (normally about 1 minute: start-up ~25 s, then the backlog drains). If `start` prints `REFUSED by the checkpoint guard` → section 7. If it prints `FAILED` → read the lines it shows, then section 9 (database) or escalate.
3. **Running but no new batch, heartbeat old** → the job hangs: `ops stop`; if that does not finish in 120 s, `ops kill`; then `ops start`.
4. **Running, committing, latency high** → a backlog is draining (after an outage or a big re-upload). Watch `lag_s` fall in the monitor log. If it is not falling after 10 minutes, volume may be above tested capacity: escalate.
5. **`last_commit_utc: database unreachable`** in the email → section 9.
6. Tell Nana's analyst, in plain words: "the live board is about N minutes behind; it will catch up by itself, nothing is lost; I will tell you when it is current."
7. After `RESOLVED`: run the reconciler (section 8) and note the incident (time down, cause) for the weekly review.

## 4b. Alert: `[CHECKOUT DROP] <category>: only N% of carts became purchases`
Who: the **promotion owner on duty** (promotions desk), not data on-call. It is a business alert: the numbers are fresh, and they say shoppers have stopped paying. The email lists the first steps (try a purchase to the end, compare the offer, decide while the sale runs).

Data on-call is involved only if the promotion owner thinks the numbers are wrong:
1. Is the data fresh? If a freshness alert (section 4) is firing, the watch is already holding itself; fix that first.
2. What does the watch see? `docker compose exec -T db psql -U kloudkart -d kloudkart -c "select * from kloudkart.v_checkout_watch"`
3. Is the minute data behind it right? Reconcile (section 8).
4. Is the watch running? `docker compose ps checkout-watch`; its log is `logs\checkout_watch.log` (one line a minute). Start it with `docker compose --profile alerts up -d checkout-watch`; state is saved, so a restart does not re-send.

Settings and why: `docs/reports/improvement_checkout_watch.md`. It flags a fall of 40% or more and stays quiet on milder falls.

## 5. Drill 1: the job was killed in the middle of a batch
What happened: the process died (kill -9, out of memory, machine reboot) while a batch was being written.
What you need to know: the batch's database transaction was either **committed whole** or **rolled back whole**; there is no half-written state. On start, Spark replays the unfinished batch: if the database already has it, the job logs `batch_skipped_already_committed` and moves on; if not, it writes it once.
1. `ops status`: expect `process : NOT RUNNING`. **Trust the `process` line.** The line below it is the dead job's last words, labelled `LAST status the job wrote (… STALE)`; it may still say `"state": "running"`.
2. Save the evidence before touching anything:
   ```powershell
   Copy-Item logs\shopper_events_v2.log "logs\incident_$(Get-Date -Format yyyyMMdd_HHmm).log"
   ```
3. `ops start`. **Do not delete or edit the checkpoint folder.** It is what tells Spark which files are done.
4. `ops logs 10`: expect the next batch to commit (or `batch_skipped_already_committed` for the replayed one), then normal batches.
5. Prove nothing was lost or doubled (section 8). Expect `RECONCILIATION PASS`.
6. Wait for the `RESOLVED` email. Write the postmortem (template: `docs/operations/postmortem.md`).

Measured (Drill 1, 2026-12-17, `docs/operations/postmortem.md`): killed 6 ms into a batch's transaction; nothing half-written; `ops start` took 86 s; the killed batch was replayed with the same 3 files and written once; 77 outage files loaded in the next batch; board current 2 min 57 s after the restart command; reconcile `RECONCILIATION PASS`.

## 6. Drill 2: a change that breaks the checkpoint
**Know which changes break it.** Spark's checkpoint stores *which files were read* (and, for Spark-side aggregations, their running state).
| Change | Breaks the checkpoint? | What to do |
|---|---|---|
| Parsing, cleaning, quarantine rules, the SQL that writes the scoreboard (all inside `foreachBatch`) | No | `ops stop`, deploy, `ops start`. If the change alters what past numbers *mean*, also rebuild the scoreboard (section 8) |
| A different source (folder → Kafka), a different landing path or file pattern | **Yes** | procedure below |
| Adding or changing a **Spark-side** aggregation (groupBy/window, watermark, dropDuplicates; new keys, new window size) | **Yes**: Spark 4.1.3 fails the first batch loudly (rehearsed 2026-12-19, `evidence/stage8/drill2_stateful_2026-12-19/`): adding the operator gives `CANNOT_LOAD_STATE_STORE`, changing its key gives `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. **Never** set `spark.sql.streaming.stateStore.stateSchemaCheck=false`, which the message suggests: it runs with mixed state | procedure below |

**Procedure: deploy as a new query version (v1 → v2). Never delete v1's checkpoint to "make it start".**
Rehearsed with archiving on (2026-12-18, a test database, a feed running throughout): every step below worked as written and reconciled (`evidence/stage8/drill2_archive_rehearsal_2026-12-18/`). First rehearsed in Drill 2 (2026-12-17) with the change "unique shoppers and buyers per category per minute" (`evidence/stage8/drill2_*`). **Stop at the first step that fails**: each step below says what success looks like.

1. **Before numbers**:
   ```powershell
   Get-Content sql\snapshot.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -x
   ```
2. **Migration** (new tables and v2 views; safe while v1 runs): `Get-Content sql\004_scoreboard_v2.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1`. Success: no `ERROR`.
3. **Stop v1**: `ops stop`. Success: `stopped cleanly`, and `ops status` says `NOT RUNNING`. Write down the before-switch numbers (raw events, board totals) from step 1's query.
4. **Declare v2 the active version** (from now on a plain `ops` acts on v2, and starting v1 is refused):
   ```powershell
   Get-Content sql\set_active_version.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -v q=shopper_events_v2 -v sb=v2 -v note="'why'"
   ```
5. **Start v2**: `ops start`. Success: `started: shopper_events_v2`. A new name means a new, empty checkpoint: v2 re-reads every file still in `landing/`. With archiving on (the default since 2026-12-18), that is only the newest file or two, because loaded files are in the archive; the day's history comes from step 6, not from re-reading files. Events already loaded are rejected as duplicates, so they cannot be counted again. Re-reads do not count as delay for the freshness alert.
6. **Give v2 the day's history**: rebuild its board from the raw events. This is safe while v2 runs:
   ```powershell
   Get-Content sql\rebuild_scoreboard_v2.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
   ```
   Success: `mismatched_cells_must_be_0 = 0`.
7. **Switch the analyst's views to v2** (one transaction; saved queries keep working, new columns are added at the end): `Get-Content sql\005_cutover_to_v2.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1`.
8. **Prove the switch-over**, once v2 is processing new files normally (`ops logs 5`):
   ```powershell
   docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all --query shopper_events_v2 --scoreboard v2
   ```
   Expect `RECONCILIATION PASS`. It proves that every file on disk is in the raw table once (nothing skipped, nothing doubled) and that the v2 board equals a recount from the raw events, including the distinct shoppers. Also check: raw events now = raw at v1 stop + `inserted` by v2 (`select sum(inserted) from kloudkart.batch_log where query_name='shopper_events_v2'`).
9. **Rollback** (if v2 is wrong): `ops stop`; switch the active version back (step 4 with `-v q=shopper_events_v1 -v sb=v1`); put the views back with `Get-Content sql\003_views.sql | …psql…` (drops and recreates them in one transaction); `ops start` (v1 resumes from its untouched checkpoint and reads the files v2 loaded as duplicates); rebuild v1's board (section 8), because events v2 inserted are in the raw table but not on v1's board.
10. **Old checkpoint**: keep `checkpoints/shopper_events_v1/` for **7 days** after v2 is accepted (it is the rollback). Then move it out of `checkpoints/` into an archive; never start the name `shopper_events_v1` again.

**What breaks a careless cutover (seen in Drill 2, attempt 1):** if `ops stop` fails and you carry on, v1 keeps writing while the analyst views read v2's board, which then misses v1's new events. Nothing is lost (the raw table has everything), but the board is wrong until you stop v1 properly and redo steps 5–7. Always check step 3's success line before going on.

## 7. Checkpoint: deleted, lost or out of step
The checkpoint is `checkpoints/<QUERY_NAME>/`. It must stay in step with the database's batch records (`kloudkart.batch_log`). On every start, the job checks this and **refuses to start** if they disagree, because starting would silently lose data (new files would be skipped as "already done").

**You may delete or move a checkpoint only when:** the job is stopped, **and** you will never start that `QUERY_NAME` again (e.g. retiring v1 after section 6, step 9). Prefer moving to deleting.

**Never:** delete it while the job runs; delete it to "fix" a crash (a crash never needs that, see Drill 1); delete it and start again with the same name (the guard will refuse); copy one in from an old backup.

**`ops start` says `REFUSED by the checkpoint guard`:**
| Message | Meaning | Fix |
|---|---|---|
| `checkpoint … is empty but the database already has batches 0..N` | someone deleted or moved the checkpoint | Find out who and why. If the folder can be put back **exactly**, put it back and start. Otherwise start as a new version with a new name, e.g. `shopper_events_v2b` (section 6, steps 4–7: set it active first, or the start is refused). Safe: it re-reads what is still in `landing/` (with archiving on, only the newest files) and duplicates are rejected |
| `checkpoint is N batches behind the database` | an old copy of the checkpoint was restored | Same: start as a new version |
| `database is N batches behind the checkpoint` | the database was restored from a backup | **Not rehearsed with archiving on: escalate to the pipeline owner, do not improvise.** Events the restored database lacks are only in the archive, and a new version reads only `landing/`. Keep the job stopped, keep every file (never delete or move archive files), and run `reconcile.py --all` to list what is missing (C1 `missing`). There is no database backup in this lab (README, known limitations), so this case cannot arise here yet |

A new version can only re-read files that are still in `landing/`; with archiving on that is only the newest few, and its history comes from the scoreboard rebuild (section 8), not from re-reading. Never delete files from `landing/` or the archive by hand.
`CHECKPOINT_GUARD=off` exists to override the guard. Do not use it unless the data owner has agreed to the data loss it can cause; starting a new version is always the better fix.

## 8. Are the numbers right? Reconcile; rebuild the scoreboard
**Reconcile.** An independent program re-reads every delivered file (in `landing/` **and** the archive) and compares it with the database (8 checks; C8 proves no file was archived before its batch committed). Took 7-9 s for 800 files.

**One day at a time.** The full check re-reads every file ever delivered, so it grows by ~28,800 files a day at today's rate. After an incident, or for the daily sign-off, check just that day (by landing time, UTC). Took 1.1 s for 60 files and 8 s for 740 on 2026-12-18:
```powershell
docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all --day 2026-12-18
```
It judges that day's files and the rows loaded from them; an event the shop re-sent from an earlier day is judged on the day it first arrived. C5 (board = raw), C7 (batch log) and C8 (archive) still cover the whole table, because they are cheap. Tested to fail when a file is archived but not loaded, or delivered but not loaded (`evidence/stage8/archive_switch_2026-12-18/09_negative_tests.txt`).
```powershell
docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all
```
Look for the line `RECONCILIATION PASS` (the JSON details follow it; any failed check is named there). `--all` first waits (up to 90 s) for the job to load every file on disk; if C6 fails with "has not loaded every file", the job is behind, not losing data: wait and re-run. While files are still arriving, drop `--all` (it then judges only files the job has already read). For a new version, add `--query shopper_events_v2`.

**Scoreboard wrong** (reconcile check C5 fails, or the next query returns rows). First see which board is live: `docker compose exec -T db psql -U kloudkart -d kloudkart -c "select * from kloudkart.active_version"`. Since Drill 2 it is **v2**:
```powershell
docker compose exec -T db psql -U kloudkart -d kloudkart -c "select count(*) from kloudkart.v_scoreboard_mismatch_v2"
```
Rebuild it from the raw events (one transaction, safe while the job runs, a few seconds):
```powershell
Get-Content sql\rebuild_scoreboard_v2.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
```
Only if the active version is v1 (after a rollback): use `v_scoreboard_mismatch` and `sql\rebuild_scoreboard.sql` instead.
It prints before/after totals and `mismatched_cells_must_be_0 = 0`. Tested on a deliberately corrupted cell during a live feed (`evidence/stage6/rebuild_test.txt`).

## 8b. The job stopped by itself (`giving_up`, `version_not_active`) or a batch fails every time
`ops logs` names the cause. The job restarts itself after a failure (back-off 5 s, 10 s, … up to 60 s), and stops for good (`ops status`: `NOT RUNNING`, status `failed`) after **6 failures in a row with no batch committed**, or 10 within 10 minutes. A job that loops for ever helps nobody; a stopped one raises the freshness alert and says why.
- **`batch N refused by the database (…)`** in `logs\shopper_events_v2.log`: one line in that batch breaks a database rule the parser does not know yet. It fails the same way on every restart, and every later file waits behind it. Nothing of the batch was written. Find the line (the log names the files), tell the data engineer, who adds a parser rule (as for NUL characters and huge quantities, `jobs\common\rules.py`, 2026-12-18), then `ops start`. Do not delete or edit the file: it is the evidence.
- **`version_not_active`**: another version was made active while this one ran (section 6). Correct behaviour: the old version stops before writing anything more. Start the active version only.
- **`file_possibly_partial`**: a file was read while it was still being copied in (it did not end with a newline). The lines it had are loaded; the rest will never be read again under that name. Ask the shop to re-send the file **under a new name**: events already loaded are refused as duplicates, the missing ones are added. Reconcile then shows the first file as partly read (C6), which is the record of what happened.
- **`catalogue_rows_ignored`**: a product in `kloudkart.ref_product` has a category the events table does not accept. Its events fall back to their own label. Fix the catalogue row.

**Exit codes**, for a scheduler or a script: `ops start` 0 started, 1 failed, 3 refused (guard, or another start in progress); `ops status` 0 running, 3 not running; `reconcile.py` 0 pass, 1 a check failed, 2 could not check (database unreachable: run it again, it is not a verdict).

## 9. Database down or full
- `docker compose ps db`: not `healthy` → `docker compose up -d db`, wait for healthy, then `ops status`. The job retries each database call 5 times with back-off (a dead connection is noticed within ~25 s), then the query fails and restarts from its checkpoint; once the database is back, it catches up by itself. If it gave up (`giving_up` in `ops logs`, section 8b), `ops start`.
- `docker compose ps`: the two watchdogs (`freshness-monitor`, `checkout-watch`) show `unhealthy` when they have stopped checking (their log is older than 1 or 3 minutes). Look at `docker compose logs --tail 20 freshness-monitor`. A full disk no longer stops them: they keep checking and say `log_write_failed`.
- Disk full → move old files out of `logs\` to other storage, and zip and move archived landing files older than the retention rule (section 0: a day's archive is kept until its `--day` check has passed and it is signed off, at least 7 days). **Never delete** a delivered file or anything inside `checkpoints\` or the database volume.

## 10. Things that look scary and are fine
| You see | It is |
|---|---|
| The shop re-uploaded an afternoon of files | Fine. Every event is rejected as a duplicate; `duplicates` rises in `batch_log`, the board does not move (tested: 50 files, 3,843 rows, totals identical) |
| Events from hours ago arrive | Fine. Counted in the minute they happened. Changes to minutes older than 30 min are logged in `kloudkart.scoreboard_late_arrivals` |
| `quarantined` > 0 | Fine. Broken rows (cut-off lines, impossible dates, bad quantities) are kept in `kloudkart.quarantine_events` with a reason, not loaded |
| `WARN FileStreamSink: Assume no metadata directory` in the stdout log | Harmless Spark notice about the glob path |
| `batch_skipped_already_committed` | The duplicate guard working after a crash |
| `landing\` is almost empty | Fine with archiving on: loaded files are in `landing\_archive\opt\kloudkart\landing\`. The newest file stays in `landing\` until a later batch moves it |

## 11. Where things are
| What | Where |
|---|---|
| Job log (JSON, one line per batch) | `logs\<query name>.log`, e.g. `logs\shopper_events_v2.log` (the active version, section 6); raw Spark output `logs\<query name>.stdout` |
| Job heartbeat | `logs\status_<query name>.json` |
| Alert log / alert state | `logs\freshness_monitor.log`, `logs\alert_state.json` |
| Checkout-drop watch log / state | `logs\checkout_watch.log`, `logs\checkout_watch_state.json` |
| Delivered files | waiting: `landing\`; loaded: `landing\_archive\opt\kloudkart\landing\` |
| Alerts inbox | http://localhost:8025 |
| Why things are built this way | `docs/decisions/ADR-*.md` |
| Escalate to | data engineering lead (owner of this pipeline); for the shop export, the e-commerce platform owner |

## Tested
Followed cold from a new PowerShell window on 2026-12-17: sections 2, 3, 5 (status/start/logs/reconcile), 7 (both guard refusals, `evidence/stage6/checkpoint_guard_tests.txt`), 8 (reconcile, mismatch check, rebuild). Log: `evidence/stage6/runbook_cold_run.txt`. Section 6 is exercised in full in Drill 2 (Stage 8).
