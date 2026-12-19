# ADR-005: Is Spark justified at this volume?

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 |
| **Decision** | **No, not at this volume.** Keep the proven Spark job for today's live scoreboard; move ingestion to the plain-Python poller before traffic grows. |
| **Evidence** | `docs/reports/load_test_report.md`, `evidence/stage7/` (14 load steps, a repeat of 6 of them on 18 Dec, the 91-minute run with archiving; per-step design comparisons, CPU/memory samples) |
| **Measured on** | consumer container 2 CPU / 4 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
Kloud Kart's feed today is **~27 events/s in ~80-row CSV files, one every ~3 s** (~2.3 M events/day if sustained), into PostgreSQL on ordinary hardware with no cloud budget. The pipeline was built on Spark Structured Streaming. Is a distributed stream processor the right tool for this, now and if traffic triples?

## Decision
**No, not at this volume.** The work per batch (split lines, parse, look up a 26-product catalogue, write to PostgreSQL) fits comfortably in one ordinary Python process. Spark adds cost and, here, a bottleneck, without adding anything the workload needs.

1. **Today:** keep the proven Spark job running for the live scoreboard. As delivered, it met the promise early in the day (p95 8.1 s) but not for a whole day: it slowed as the day's folder grew (the slowest file in a batch waited 30.3-30.6 s once ~700 files had landed, `evidence/stage8/drill2_09_switchover_proof.txt`; README, known limitations). It is the system the drills, alert and runbook are written for. **Option B has been on since 18 December**, after it held the promise at today's rate for 91 minutes and 1,800 files with no file over 30 s and no upward trend (`docs/reports/load_test_report.md`, long run), and a kill mid-batch with it on reconciled exactly (`evidence/stage8/archive_switch_2026-12-18/`). A full day is untested.
2. **Before traffic grows** (promotion season, or any plan to triple): move ingestion to the poller. The cutover is the runbook's new-version procedure (§6): stop Spark, start the poller under its own query name; files Spark already loaded are rejected as duplicates by the database, so nothing is double-counted. Before that, repeat on the poller the Stage 4 crash tests and the Stage 5 alert test, and add poller commands to `ops.sh` and the runbook.
3. **Until then**, if a flash sale is planned at ≥ ×3 traffic, treat it as a known risk: the freshness alert will fire, and data will catch up within ~35 s after the peak (measured).

## Evidence (same events, same writer, same database, same 5 s trigger)
Figures in brackets: the repeat on 18 December with other apps busy on the laptop (`docs/reports/load_test_report.md`, "Repeat run"). Spark's figures moved a lot; the poller's did not.

| Traffic | Spark p95 | Spark files > 30 s | Poller p95 | Poller files > 30 s |
|---|---:|---:|---:|---:|
| ×1 today (27/s) | 8.1 s | 0% | 5.9 s | 0% |
| ×3 (81/s) | 15.3 s (34.6 s on a busy laptop) | 0% (12%) | 6.1 s (6.1 s) | 0% |
| **×3 + flash sale (176/s)** | **29.7 s (42.9 s)** | **5% (21%)** | **6.1 s (6.4 s)** | **0%** |
| ×10 (270/s) | 108 s (55.7 s with archive) | 93% (76%) | 6.7 s | 0% |
| ×40 (1,081/s) | 300 s (296.5 s with archive) | 99% (97%) | 10.4 s | 0% |
| ×80 (2,161/s) | not run | | 9.9 s | 0% |
| ×160 (4,320/s asked) | not run | | **145 s** | **91%** |

| Footprint at today's volume | Spark | Poller |
|---|---:|---:|
| Memory | ~1.4 GiB | ~27 MiB |
| CPU (of one core, average) | 71% | 0.6% |
| Start-up before first batch | ~25 s with archiving on (22-24 s measured; 86-91 s without, once `landing/` is full) | < 1 s |
| State to keep in step | Spark checkpoint **and** database (needs the checkpoint guard) | the database only |

Both designs loaded **exactly the same rows** at every step (`compare_<step>.json`) and on the live data (every column of every row).

**Why Spark struggles here:** its file source re-lists the whole folder and checks every file it has ever seen, every trigger. That took up to 112 s at 1,200 files while the CPUs were half idle. More CPUs would not fix it. Spark's own `cleanSource=archive` halves the damage at ×10 and does nothing at ×40 (`docs/reports/load_test_report.md`).

## Alternatives considered
| Option | For | Against | Verdict |
|---|---|---|---|
| **A. Keep Spark as built** | Proven in Stages 4–6 (kill tests, alert, runbook); meets 30 s today early in the day, slowing to ~30 s as the day's folder grows | Misses 30 s in a ×3 flash sale (the rubric's "survives tripling"); 1.4 GiB and a busy CPU for 27 events/s; checkpoint must be kept in step with the database | Acceptable **today only** |
| **B. Spark + `cleanSource=archive`** | Small change; stops the folder growing; at today's rate held 30 s for 91 min / 1,800 files (p95 12.4 s, 0 late) | Still fails from ×10; moves every file twice over a slow mount; the reconciler and a new version must read the archive too | **Done (18 Dec)** while Spark stays: it fixes the long-day slowdown at today's volume, not growth |
| **C. Bigger machine for Spark** | No code change | The bottleneck is listing, not CPU (CPU ~50% used): money for no gain | Rejected |
| **D. Plain-Python poller** (`jobs/poller.py`) | Holds to ×80 at p95 ≤ 10.4 s (2,161 events/s, measured 19 Dec); breaks at ×160 (loads 1,669 of 4,320 events/s asked); ~1/50 of the memory; no checkpoint to drift (the database is the checkpoint); same writer and duplicate guards, so the same proofs apply to the data | Built today; the crash, alert and runbook drills were done on Spark and must be repeated on it; one process: no horizontal scale-out; no Spark API for future stateful work | **Recommended**, after the steps below |
| **E. Spark with a queue (Kafka/Redpanda) instead of a folder** | No folder listing at all: built and measured in ADR-006, it held p95 7.6 s at ×40 (folder: 300 s) | A broker to run and keep redundant; same Spark memory (1.3 GiB); needs the shop export to publish to the queue | Viable later; not before the fashion sale (ADR-006) |

## When Spark *would* be justified (the flip points)
Re-open this decision if any of these become true:
- **Volume above about 2,000 events/s sustained (≈ 75 × today's 27/s).** Measured on 19 December (`docs/reports/load_test_report.md`): the poller held ×80 (2,161 events/s, p95 9.9 s) and broke at ×160 (asked 4,320/s, loaded 1,669/s, p95 145 s). So the flip point lies between 2,024 and 4,320 events/s on this box; plan the move at **2,000 events/s**, the last rate measured to hold. Above it the answer is Spark on a queue (option E: no folder listing, several consumers), not Spark on the folder, which already fails from ×10.
- **Stateful stream logic**: joins between streams, sessionisation, windows over hours with watermarks. That is where Spark earns its complexity; today all aggregation is a simple add in SQL.
- **A partitioned queue with many consumers** where parallel, coordinated reading matters more than per-node cost. Measured in ADR-006: on a queue, Spark held ×40 at p95 7.6 s, so the folder listing, not Spark itself, set the limit found here.
- **Team standard**: if the company already runs Spark clusters and on-call knows them, operating one more Spark job may be cheaper than operating a bespoke poller. Not the case here (one machine, no cluster).

## Consequences
- The memo to Nana can say plainly: the expensive tool is not needed for this volume; a simpler one is faster and cheaper on the same hardware.
- Keeping two implementations of the parsing rules (`parsing.py`, `pyparse.py`) is a drift risk. It is controlled by `compare_designs.py`, which must pass before any parsing change ships, and it ends at cutover, when Spark is retired.
- The comparison already paid for itself: it exposed a real Spark bug (every streamed row recorded `line_no = 1`, because `.text()` silently overrides `.option("wholetext")`). It is fixed, the 58,278 affected rows are repaired, and the reconciler now checks it.
