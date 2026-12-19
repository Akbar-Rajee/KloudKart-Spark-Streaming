# Latency report — landed to queryable

**Question:** is a shopper event queryable in PostgreSQL within **30 seconds** of its file landing?
**Answer: yes, in steady operation, with wide margin** (p95 7.5 s, worst 14.8 s, 0 of 100 files over 30 s). It is **not** met while the job is down or restarting: the job takes ~22-25 s to start, and files that land while it is down arrive late by the outage plus the start-up (40–70 s in the Stage 4 crash tests; 49.8 s worst after a 27 s outage on 19 December, back to normal in the next batch), which is what the freshness alert is for. With archiving on (from 18 December) steady-state p95 is 10.2 s over 15 minutes (19 December, `evidence/stage8/hardening_2026-12-19/`) and 12.4 s over 91 minutes on a busy laptop (`load_test_report.md`); the 7.5 s above was measured before archiving.

## Machine (every number below)
Spark 4.1.3 container pinned to **2 CPUs / 4 GiB** (driver 2 GiB), local mode, `defaultParallelism=2`; PostgreSQL 16.16 on the same host with no CPU or memory limit. Host: Intel i7-10510U (4 cores / 8 threads), 31 GB RAM, Windows 11 + Docker Desktop (WSL2). `landing/` and `checkpoints/` are Windows bind mounts. Details: [evidence/environment.md](../../evidence/environment.md).

## How it is measured
- **Landed** = the file's modification time (`_metadata.file_modification_time`), i.e. when the producer finished writing it.
- **Queryable** = `batch_log.committed_at`, `clock_timestamp()` taken just before `COMMIT` in the transaction that made the file's rows visible.
- Per file: `v_file_latency.landed_to_queryable_s`. Per batch: `v_batch_latency.worst_file_latency_s` (oldest file in the batch).
- **Clock skew** between the Windows host (mtime) and the containers (commit time) was measured at **< 1 s** (three probes, [evidence/stage3/clock_skew.md](../../evidence/stage3/clock_skew.md)).
- Job settings: trigger 5 s, `maxFilesPerTrigger` 500. Feed: `event_generator.py --cohort Cohort_1` (one file every 3 s, 26.7 events/s).

## Results (real runs, 2026-12-17)

| Period | Files | p50 | p95 | Max | > 30 s |
|---|---:|---:|---:|---:|---:|
| **a) Normal live feed** (5-min generator run) | 100 | **4.9 s** | **7.5 s** | 14.8 s ¹ | **0** |
| b) Re-upload burst: 50 files dropped in 20 s | 50 | 12.6 s | 20.0 s | 21.0 s | 0 |
| d) Stale backlog, 30 files in reverse order | 30 | 7.4 s | 9.7 s | 9.8 s | 0 |
| c) Recovery tests (job deliberately crashed) | 6 | 69.1 s | 101.2 s | 101.7 s | 6 |
| e) Files that landed during a `kill -9` outage | 25 | 53.5 s | 66.9 s | 68.7 s | 25 |

¹ The first batch after a cold start (JVM warm-up), before the warm-up fix below.
Sources: [evidence/stage3/latency_run1.txt](../../evidence/stage3/latency_run1.txt), [evidence/stage4/latency_by_period.txt](../../evidence/stage4/latency_by_period.txt).

**Did 30 s hold?** In every period where the job was running, **yes**, including a 50-file re-upload burst (max 21 s). It broke only while the job was deliberately down; in those periods it measures how long recovery takes, not how fast processing is.

## Where the time goes (steady state, Spark's own progress metrics, 63 batches)

| Step | p50 | p95 | Notes |
|---|---:|---:|---|
| Waiting for the next trigger | 0–5 s | 5 s | Average 2.5 s; set by the 5 s trigger |
| `latestOffset`: list the landing folder | 0.94 s | 2.46 s | Windows bind mount. Grows with the number of files in the folder (see risks) |
| `addBatch`: our `foreachBatch` (parse + write) | 1.18 s | 9.95 s ² | |
| ↳ of which, the PostgreSQL transaction | **20 ms** | **50 ms** | `COPY` + one set-based merge; 135 ms for a 2,564-line batch |
| Offsets + commit log (checkpoint writes) | 0.30 s | 0.51 s | |

² The p95 is the first batch after each of 5 test restarts. Spark generates and compiles code for a query plan the first time it runs (~9 s on 2 CPUs).

Breakdown: [evidence/stage4/latency_breakdown.txt](../../evidence/stage4/latency_breakdown.txt).

## Change made because of these numbers: warm-up before listening
The first batch after every restart spent ~9–11 s inside Spark compiling the plan, adding that much to every recovery. The job now runs its exact batch plan once on a two-line in-memory file **before** the query starts (`warm_up()` in `jobs/stream_events.py`, writes nothing).

| First batch after a restart | Spark time in `foreachBatch` |
|---|---:|
| Before (batches 66, 67, 68) | 9.8 s, 11.2 s, 9.9 s |
| **After** (batch 70) | **2.9 s** |

Warm-up itself takes ~13 s but happens before any file is waited on. `ops.sh start` returns only when the query is really listening (~29 s after the command at the time; 22-24 s with archiving on, 18 Dec).

## Recovery time (from the `kill -9` test)
`kill -9` 11:51:52 → restart command 11:52:02 → first commit 11:52:40 → backlog cleared 11:52:48. **48 s from kill to first commit**, of which ~38 s was start-up. With the warm-up fix and an immediate restart, expect ~35 s from restart command to the first commit. A crash therefore always breaches 30 s for the files that land around it, so detection (freshness alert) and fast restart (runbook) matter more than shaving processing time.

## Risks to the 30-second target, and their margin
| Risk | Today | When it bites | Mitigation |
|---|---|---|---|
| Listing a growing landing folder over the Windows bind mount | ~1–2.5 s with 100–200 files; **6.7–8.7 s with 540 files** (measured 2026-12-17 13:08, Stage 6); one batch reached 30.2 s | Many thousands of files (a full day is ~28,800 files at one per 3 s) | **Done 2026-12-18:** processed files are archived out of the watched folder (`CLEAN_SOURCE=archive`; 91 min at today's rate, 0 files over 30 s; `load_test_report.md`). A Docker volume for `landing/` remains an option; measured under load in the load test |
| Trigger wait | 5 s worst case | — | Could go to 2 s; costs more empty listings |
| A large catch-up batch after downtime | 23 files in 3.1 s; 33 files in 3.8 s | Hours of backlog | `maxFilesPerTrigger` bounds each batch; a 1,909-line catch-up batch took ~4 s end to end (~450 events/s, roughly 15–20× the normal feed rate) |
| Job crash | the outage plus ~22-25 s of start-up for files landing during it (40–70 s in Stage 4; 49.8 s after a 27 s outage, 19 Dec) | Any crash | Freshness alert + runbook |
