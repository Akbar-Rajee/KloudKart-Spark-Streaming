# Load test: how far does this go, and does a simpler design do better?

Run 2026-12-17, 13:24–14:16 UTC. Raw results: `evidence/stage7/load_results.jsonl` (one line per design × step), CPU/memory samples `evidence/stage7/stats_*.csv`, generator output `evidence/stage7/gen_*.log`. Repeat with `bash tools/load_test.sh spark|poller [steps]`.

## Machine (every number below)
| | |
|---|---|
| Consumer (both designs) | Container `spark`: **2 CPUs, 4 GiB** (Spark driver 2 GiB), Spark 4.1.3 local mode / Python 3.10 + psycopg 3 |
| Database | PostgreSQL 16, own container, CPU not pinned |
| Producer | `event_generator.py` as shipped, on the Windows host, writing into the bind-mounted folder |
| Host | Intel i7-10510U (4 cores / 8 threads), 31 GB RAM, Windows 11, Docker Desktop (WSL2) |
| CPU % | of one core: 200% = both of the container's CPUs |

## Method
- **Steps**: today's rate (27 events/s), ×3, ×3 + flash sale, then beyond: ×10, ×20, ×40. Rate set with the generator's own `--rate`; file count fixed with `--max-batches`, so both designs get **identical events** (same cohort `Load_<step>`).
- The generator writes files of a fixed size (~80 rows; ~176 in a flash sale), so **more traffic = more files**, not bigger files. That matters (see "why").
- Each step: a fresh folder, a fresh query name, a **separate database** per design (never the live tables), the live job stopped (same 2 CPUs). Trigger 5 s for both.
- **Latency** = file landed (mtime) → its batch committed (`v_file_latency`), every file. **Caught up** = seconds from the generator stopping to the last file committed.
- **Correctness was checked, not assumed:** at every step both designs loaded exactly the same events (time-independent columns identical) and the same quarantine counts by reason (`evidence/stage7/compare_<step>.json`, all `AGREE: true`). On the 544 live files they agree on **every column of every row** (`parity_spark_vs_poller.json`).

## Results
**Asked vs achieved rate**: the generator hit the asked rate within 1 event/s at every step (27, 81, 176, 270, 541, 1,081 events/s), so the producer was never the bottleneck. **Loaded events/s** = lines loaded ÷ (time from the first file landing to the last file committed): when it falls below the achieved rate, the design is falling behind the feed.

### Spark Structured Streaming (the delivered design)
| Step | Asked / achieved events/s | Loaded events/s | Files | p50 | p95 | Worst | Files > 30 s | Caught up | Listing p50 / max | CPU avg / max | Memory max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ×1 today | 27 / 27 | 26 | 60 | 5.8 s | **8.1 s** | 9.4 s | **0** | 9 s | 1.0 / 2.8 s | 71% / 187% | 1.4 GiB |
| ×3 | 80 / 81 | 76 | 180 | 9.1 s | **15.3 s** | 20.1 s | **0** | 13 s | 3.0 / 8.2 s | 103% / 204% | 1.3 GiB |
| ×3 + flash | 175 / 176 | 148 | 180 | 9.9 s | **29.7 s** | 34.9 s | **9 (5%)** | 35 s | 2.7 / 13.0 s | 101% / 198% | 1.3 GiB |
| ×10 | 270 / 270 | 159 | 400 | 73.4 s | 108 s | 114 s | 372 (93%) | 85 s | 20.2 / 41.5 s | 94% / 221% | 1.2 GiB |
| ×20 | 540 / 541 | 216 | 600 | 106 s | 151 s | 156 s | 585 (98%) | 140 s | 39.4 / 51.9 s | 103% / 224% | 1.4 GiB |
| ×40 | 1,080 / 1,081 | 266 | 1,200 | 276 s | 300 s | 305 s | 1,182 (99%) | 277 s | 34.9 / 112 s | 86% / 223% | 1.4 GiB |

### Plain-Python poller (`jobs/poller.py`: same parsing rules, same database writer, no Spark)
| Step | Asked / achieved events/s | Loaded events/s | Files | p50 | p95 | Worst | Files > 30 s | Caught up | Listing p50 / max | CPU avg / max | Memory max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ×1 today | 27 / 27 | 27 | 60 | 3.6 s | **5.9 s** | 6.1 s | **0** | 4 s | 0.02 / 0.3 s | 0.6% / 4% | 27 MiB |
| ×3 | 80 / 81 | 79 | 180 | 3.8 s | **6.1 s** | 7.2 s | **0** | 7 s | 0.03 / 0.4 s | 0.9% / 6% | 27 MiB |
| ×3 + flash | 175 / 176 | 174 | 180 | 3.9 s | **6.1 s** | 7.1 s | **0** | 6 s | 0.04 / 0.8 s | 1.5% / 10% | 28 MiB |
| ×10 | 270 / 270 | 261 | 400 | 4.5 s | **6.7 s** | 7.2 s | **0** | 7 s | 0.1 / 0.6 s | 2.7% / 14% | 28 MiB |
| ×20 | 540 / 541 | 519 | 600 | 5.8 s | **8.6 s** | 10.7 s | **0** | 7 s | 0.2 / 1.4 s | 6.3% / 19% | 29 MiB |
| ×40 | 1,080 / 1,081 | 1,020 | 1,200 | 7.9 s | **10.4 s** | 11.3 s | **0** | 9 s | 0.6 / 2.3 s | 11.1% / 24% | 32 MiB |
| ×80 (19 Dec) | 2,160 / 2,161 | 2,024 | 2,400 | 7.4 s | **9.9 s** | 11.6 s | **0** | 7 s | 0.4 / 0.7 s | 12.2% / 40% | 59 MiB |
| ×160 (19 Dec) | 4,320 / 4,320 | **1,669** | 4,800 | 104 s | 145 s | 149 s | 4,390 (91%) | 143 s | 5.3 / 11.9 s | 15.5% / 76% | 87 MiB |

×80 and ×160 were run on 19 December to find where the poller breaks (`evidence/stage7/run_poller_x80_x160.log`; every row accounted for: ×160 inserted 377,675 + 3,845 duplicates refused + 4,023 quarantined = 385,543 rows written). The generator delivered the asked rate both times, so the break at ×160 is the poller's, not the producer's.

Database container, both designs: average 2–17% CPU, peaks of 60–143% during the largest batches. **The database was never the bottleneck.**

## What the numbers say
1. **Today and ×3, on a quiet machine: both designs keep the 30-second promise.** Spark p95 8.1 → 15.3 s; poller 5.9 → 6.1 s. On a busy machine Spark does not hold ×3 (repeat run below).
2. **"Survives tripling"**: Spark survives plain ×3 only on a quiet machine, and **not ×3 during a flash sale** in either run (p95 29.7 s and 42.9 s). The poller does both at p95 6.1-6.4 s in both runs.
3. **Beyond**: Spark falls behind from ×10 and never catches up while the feed runs (p95 108 → 300 s). The poller stays under 12 s up to **×80 (2,161 events/s, p95 9.9 s)** and **breaks at ×160**: asked 4,320 events/s, it loaded 1,669/s and p95 rose to 145 s. Its CPU stayed low (15 % of one core on average), so the limit is not computing: it is waiting on reading 53 files a second from the Windows folder mount and on writing them (the database peaked at 112 %). These two were not separated further. **Measured ceiling on this box: between 2,024 and 4,320 events/s, about 75-160 × today.**
4. **Why Spark falls behind: listing, not computing.** Each trigger, Spark's file source re-lists the whole folder and checks every file it has ever seen. That step (`latestOffset`) grew from 1 s to **112 s** as the folder grew to 1,200 files, while CPU stayed at about half of what the container has. The disk is not the cause: plain Python lists *and* stats a 540-file folder in **0.6 s**; Spark took **~10 s** for the same folder (`evidence/stage7`, Stage 6 measurement). Big triggers also make huge batches (×40: 4 batches for 1,200 files), so a file can wait for a whole slow cycle.
5. **Why the poller does not**: it lists names only (milliseconds), reads details only for files it has not seen, and its "checkpoint" is the database's file manifest, so there is nothing else to scan.
6. **Footprint**: Spark holds ~1.3–1.4 GiB and a busy CPU even at today's volume; the poller uses ~30 MiB and ~1% CPU.

## Caveats (what this does not show)
- One machine. Today, ×3 and ×3 flash were run twice (repeat below); ×10 to ×40 once; ×80 and ×160 once, poller only (Spark already fails from ×10). The repeat showed Spark's run-to-run spread is large when the laptop is busy, so single Spark figures are best-case figures from a quiet machine. Small differences (e.g. 5.9 vs 6.1 s) are not meaningful.
- Steps last 2–3 minutes; a full day (~28,800 files at today's rate) was not run. Spark's listing grows with the folder, so a long day is worse than these steps, unless processed files are moved out (tested below).
- The folder is a Windows bind mount, slower per file than a Linux disk. Both designs used the same folder.
- The poller ran inside the Spark container (same 2 CPU / 4 GiB limit), so it had no advantage in hardware.

## Repeat run (18 December): how steady are these numbers?
The first run had one run per step. The three steps that decide "survives tripling" were repeated for both designs on 18 December 2026 (16:25-16:48 UTC), same script, same machine and limits, new events of the same shape (cohort `Load_<step>_r2`, so the database did not reject them as already seen; `COHORT_SUFFIX=_r2 RUN=r2 bash tools/load_test.sh spark x1 x3 x3f`). The laptop was **not quiet**: chat and video apps were open, and the host processor showed **77 % load** just after the run with none of our containers busy. On 17 December the machine was idle.

| Step | Spark p95 run 1 → run 2 | Spark files > 30 s | Spark listing p50 | Spark CPU avg | Poller p95 run 1 → run 2 | Poller files > 30 s |
|---|---:|---:|---:|---:|---:|---:|
| ×1 today | 8.1 → **20.2 s** | 0 → 0 / 60 | 1.0 → 3.7 s | 71 → 109% | 5.9 → 5.9 s | 0 → 0 |
| ×3 | 15.3 → **34.6 s** | 0 → **21** / 180 | 3.0 → 6.7 s | 103 → 100% | 6.1 → 6.1 s | 0 → 0 |
| ×3 + flash | 29.7 → **42.9 s** | 9 → **37** / 180 | 2.7 → 7.0 s | 101 → 106% | 6.1 → 6.4 s | 0 → 0 |

Raw results: the `_r2` lines of `evidence/stage7/load_results.jsonl`, `stats_load_*_r2.csv`, `gen_load_*_r2.log`. Both designs again loaded the same events (identical `data_lines` per step).

**Reading it:**
- **Spark's latency depends on what else the machine is doing; the poller's does not.** With the same files, Spark's listing step took 3-4 times longer on the busy laptop, and its p95 more than doubled at today's rate. The poller, using about 1 % of a core, did not move.
- **"Survives plain ×3" needs a quiet machine.** On the busy laptop Spark missed 30 s for 12 % of files at plain ×3.
- **Nothing in the decision changes; it gets stronger.** ADR-005 already recommends the poller. The repeat adds that Spark is also the less predictable design.
- The container's memory reading in the poller steps was 157 MiB against 27 MiB in run 1. Docker's figure includes file cache, and in run 2 the Spark steps had just run in the same container. Use run 1's ~30 MiB for the poller itself.

## Spark's own remedy: `cleanSource=archive`
To be fair to Spark, its built-in fix for a growing folder was tested too: `CLEAN_SOURCE=archive` makes the file source move each processed file into `landing/_archive/` so the next listing is smaller. Same steps, same machine, same events (`compare` not needed: same code path as Spark).

| Step | Design | p95 | Worst | Files > 30 s | Caught up | Listing max | CPU avg |
|---|---|---:|---:|---:|---:|---:|---:|
| ×10 | Spark | 108 s | 114 s | 372 / 400 | 85 s | 41.5 s | 94% |
| ×10 | **Spark + archive** | **55.7 s** | 61.9 s | **305 / 400** | 47 s | 13.3 s | 106% |
| ×10 | Poller | 6.7 s | 7.2 s | 0 / 400 | 7 s | 0.6 s | 2.7% |
| ×40 | Spark | 300 s | 305 s | 1,182 / 1,200 | 277 s | 112 s | 86% |
| ×40 | **Spark + archive** | **296.5 s** | 300.9 s | **1,163 / 1,200** | 279 s | 86.6 s | 91% |
| ×40 | Poller | 10.4 s | 11.3 s | 0 / 1,200 | 9 s | 2.3 s | 11.1% |

**Reading it:** archiving halves Spark's latency at ×10 but still misses 30 s for 76% of files; at ×40 it changes almost nothing. Spark archives a file only after its batch commits, and when each cycle takes a minute the folder refills faster than it is cleaned. Archiving also moves every file a second time over the same slow mount. It is worth having for a long, quiet day (it stops the folder growing for ever), but it does not buy the headroom the poller has.

## Long run at today's rate, with archiving (18 December)
The question left open above: Spark without archiving slows as the day's folder grows (the slowest file waited 30.3-30.6 s once ~700 files had landed, Drill 2). Does archiving, which keeps the folder small, hold the promise over a long stretch at today's rate? Archiving had only been tried at ×10 and ×40, where nothing could keep up.

**Run:** `RUN=r3 GEN_MINUTES=100 bash tools/load_test.sh sparkarchive long`, 18 December 2026, 17:01-18:33 UTC. 27 events/s (today's rate), **1,800 files over 91 minutes**, same machine and limits as above. The laptop was kept awake and on mains power, but was **busy**: host processor load median 66 %, range 27-100 %, sampled every 30 s (`evidence/stage7/host_cpu_long_r3.csv`). The longest gap between landed files was 4.6 s, so the machine did not sleep.

| | Result |
|---|---|
| Files over 30 s | **0 of 1,800** |
| p50 / p95 / worst | 7.9 s / **12.4 s** / 23.2 s |
| Caught up after the feed stopped | 8 s |
| Listing per trigger, p50 / max | 3.4 s / 9.9 s |
| Spark container CPU avg / memory max | 42 % of one core / 2.0 GiB |

**Over time** (p95 per 15 minutes): 18.2 s in the first 15 minutes (start-up warm-up), then 11.6, 10.8, 12.1, 12.0, 11.8 s. **No upward trend**: with archiving, the folder holds only the few files not yet loaded, so the listing does not grow.

**Correctness** (`evidence/stage7/reconcile_long_r3.json`): this run's 144,278 events and 1,591 quarantined lines are exactly what the 1,800 files contain; 0 missing, 0 on the wrong source line, every file read whole, scoreboard equal to the raw events. (The test database also holds the earlier archive tests' events, which the checker lists as "unexpected"; the note in the file explains.)

**What this shows, and what it does not:**
- At today's rate, with one setting on, Spark held the 30 s promise for 91 minutes and 1,800 files, more than twice the point where it failed without archiving, on a busy laptop.
- A full trading day (~28,800 files) was **not** run. Spark also keeps a log of every file it has read; it did not slow the job here, but over a full day it is untested.
- Archiving changes two procedures: the reconciler must read the archive folder plus the last file (Spark archives a file only after a later batch), and a new query version can no longer re-read the day's files from `landing/` (the board is rebuilt from the database instead, which the runbook already does in §6 step 6). After this run archiving was **switched on in the live job** (`docker-compose.yml`, `CLEAN_SOURCE=archive`), the reconciler taught to read the archive (and a new check, C8, that no file is archived before its batch commits), and a kill mid-batch with it on reconciled exactly (`evidence/stage8/archive_switch_2026-12-18/`).
- It does not change the load results: at ×3 flash and above, archiving does not save Spark (table above).

## Conclusion
On this machine and this feed, **the plain-Python poller meets the 30-second promise up to ×80 today's volume (p95 9.9 s at 2,161 events/s) with ~1/8 of one CPU and under 60 MiB**, loading exactly the same data, and breaks at ×160. **Spark meets it up to ×3 on a quiet machine (not on a busy one), misses it in a ×3 flash sale, and fails beyond**, held back by its file-source listing, not by computing power, and archiving does not change that under load. At today's rate, archiving does keep Spark under 30 s over a long stretch (91 minutes, 1,800 files, 0 late; section above). The decision this feeds is `docs/decisions/ADR-005-is-spark-justified.md`.
