# Lab 5B — Live Shopper Activity at Kloud Kart: Staged Plan

> Working plan for building, proving and documenting the streaming pipeline.
> Each stage ends with a **checkpoint**: something you can run or open that shows the stage is done.
> Tick the boxes as we go.

---

## 0. What the client actually wants (read this first)

Before any technology, restate the problem in Nana's terms. Every decision we make has to trace back to one of these:

| # | Nana's need | What it means for us technically | Rubric line |
|---|---|---|---|
| N1 | Live numbers **< 30 s old** | Measure *file landed → row committed in PostgreSQL*, on a real run | Apply (ingestion), docs/reports/latency_report.md |
| N2 | **Never count twice**; daily purchases = Finance | Idempotent writes for raw events **and** scoreboard, proven with re-upload tests | Apply/Create (processing) |
| N3 | Survives a hiccuping feed (out of order, re-sent) | Dedup on a business key, late-data policy, quarantine instead of crash | Apply/Create |
| N4 | **Proof**, not promises | Evidence folder: logs, SQL output, counts that reconcile | Every line |
| N5 | Per-category scoreboard (view / cart / purchase) updating ~1 min | Scoreboard table in PostgreSQL, duplicate-safe | Apply/Create, memo |
| N6 | Hear from the system when numbers go stale | Freshness alert → Mailpit email, fires and clears | Operations |
| N7 | "Do we even need Spark?" | Load test + a *real* simpler alternative run side by side | Load test + ADR |

Hard constraints (fail if broken):
- **No password anywhere** except your local, git-ignored `.env`.
- Every throughput/latency number states **CPU and memory** (Spark container: 2 CPUs / 4 GB).
- PostgreSQL stays. No cloud.

---

## 1. What I found reading the lab files (senior review)

### 1.1 The feed (from `event_generator.py`)
Reading the simulator tells us **where to look**; the diagnosis numbers must still come from the actual landed data for our cohort.

| Area | What the generator does | Likely verdict |
|---|---|---|
| Event type | 15 spellings (`view`, `View`, `PAGE_VIEW`, `product_view`, `cart_add`, `AddToCart`, `PURCHASE`, `checkout` …) | Normalise to 3 canonical types — **not** an error |
| Timestamps | 4 valid formats: `YYYY-MM-DD HH:MM:SS`, ISO with `+00:00`, **epoch millis**, `DD/MM/YYYY HH:MM` | Parse all four; only truly invalid ones go to quarantine |
| Bad timestamps | `""`, `0000-00-00…`, `not_a_date`, `2026-13-45 99:99:99` | Quarantine |
| Late events | ~3 % are 2–24 min late, ~0.4 % are 2–30 **hours** late | Real events → raw table must keep them (Finance), policy needed for the scoreboard |
| Prices | ~1.1 % in **pesewas** with currency `GHp` (×100) | Convert ÷100 — a valid row, not junk (decoy) |
| Prices | `""`, `N/A`, `null`, `GHS 240.00`, `1,240.00` | Some salvageable, some quarantine — judgement call |
| Quantity | `0`, `-1`, `-2` | Quarantine |
| Product | blank product_id, or unknown ids 50000–59999 | Judgement call (quarantine vs keep with flag) |
| Session | blank session_id | Probably keep (event_id is the key) |
| Category | case/space variants (`fashion`, `Groceries `) | Normalise |
| City | `Accra, Greater Accra` (quoted comma), `Lagos` | Valid (decoys) — a correct CSV parser handles the quote |
| Customer | ~42 % blank customer_id | Guest shoppers — valid (decoy) |
| Duplicates | exact duplicate rows inside a file (~22 % of files) | Dedup on `event_id` |
| Re-sent ids | old `event_id` reused in a later file (~14 % of files) | Dedup on `event_id`; log conflicts |
| **No header** | ~2 % of files have **no header row** | ⚠️ `header=true` would silently eat the first event → read headerless and drop header lines by value |
| Extra column | ~1.5 % of files add `ab_variant` | Tolerate extra column |
| Truncated rows | ~0.25 % of rows cut short | Quarantine with raw line kept |
| **Non-atomic write** | ~2 % of files are **copied** into place instead of renamed | ⚠️ Spark could read a half-written file and never re-read it → silent row loss. Needs a reconciliation guard |
| Re-upload | `--replay` copies an afternoon of files under **new names** | Spark sees them as new files → the database must absorb them |

### 1.2 The infrastructure (`docker-compose.yml`, `Dockerfile`, `.env.example`)
- Spark 4.1.3 in **local mode**, pinned to **2 CPUs / 4 GB**; PostgreSQL 16; optional Redpanda (Kafka API) and Mailpit (alerts).
- `psycopg` is installed in the Spark image → we can run `INSERT … ON CONFLICT … RETURNING` inside `foreachBatch` (plain JDBC can't).
- `landing/`, `checkpoints/`, `jobs/` are bind-mounted from Windows. **Windows bind mounts are slow at listing growing folders** — we must measure what that costs against the 30 s budget, and switch to a Docker volume if needed.
- There's **no `.gitignore`** in the repo yet → first thing we fix, before `.env` exists.

### 1.3 Real-world design principle we'll follow
> **Spark's checkpoint is not the source of truth for "already counted". PostgreSQL is.**

`foreachBatch` is *at-least-once*: after a crash, the same batch can run again. A re-upload arrives as *new files*, so Spark's checkpoint can't recognise it either. So every write is made safe **in the database**, with three separate guards:
1. **Batch sentinel** — `(query_name, batch_id)` claimed in the same transaction → a replayed Spark batch is a no-op.
2. **Business key** — `event_id` primary key with `ON CONFLICT DO NOTHING` → a re-sent event is never stored twice.
3. **Scoreboard from what was newly inserted** — `RETURNING` tells us which rows were genuinely new; only those increment the scoreboard.

All three happen in **one transaction**: either everything for a batch commits, or nothing does. This is the same pattern used in production with Kafka, files, or any at-least-once source — which is why the queue swap later is cheap.

---

## 2. Repository layout
Planned at the start, settled in Stage 10: see **Repository layout** in the root `README.md` (one source of truth, so the two cannot drift). Documents live under `docs/` (decisions, reports, operations, client); code under `jobs/`, `sql/`, `tools/`; proof under `evidence/`.

---

## 3. Stages

### Stage 0 — Environment & hygiene  *(~30 min)*
- [x] `.gitignore` (`.env`, `landing/`, `checkpoints/`, `__pycache__`, evidence bulk data)
- [x] Move compose/generator to repo root so the project runs from one place
- [x] Create `.env` with a **randomly generated** password (never shown, never committed)
- [x] `docker compose up -d --build`, verify Spark + PostgreSQL talk to each other
- [x] Record the machine spec (host CPU/RAM, container limits) in `evidence/environment.md`
- **Checkpoint:** a Spark one-liner inside the container reads a row from PostgreSQL. `git status` doesn't show `.env`.
- **Cohort:** `Cohort_1`

### Stage 1 — Data diagnosis → `docs/reports/data_findings.md`  *(rubric: Analyze)*
- [x] Run the generator for its normal 20 minutes (and once with `--flash-sale`) under your cohort
- [x] Batch profiler (Spark, explicit all-string schema, raw lines kept) that counts every defect class
- [x] Measure the normal feed rate in events/second (needed for the load test)
- [x] Reconcile: `lines in files = header lines + accepted + quarantined (+ duplicates)`, per class
- [x] Rank by danger to revenue; list the decoys (looks wrong, is fine)
- **Checkpoint:** one table where every row of the feed is accounted for, top to bottom.
- **Result:** normal 26.7 ev/s, flash 58.4 ev/s; 31,999 → 31,330 distinct events, all reconciled; 15 findings + 10 decoys in `docs/reports/data_findings.md`. Catalogue seeded (`sql/002_seed_catalogue.sql`).

### Stage 2 — Database design → `sql/`
- [x] `shopper_events` (raw, PK `event_id`), `quarantine_events` (raw line + reason), `event_id_conflicts`
- [x] `batch_log` (sentinel + per-batch metrics: rows in, inserted, duplicates, quarantined, landed→committed latency)
- [x] `file_manifest` (rows seen per file → reconciliation, catches half-read files)
- [x] `scoreboard_minute` (per minute × category: views, carts, purchases)
- [x] Views for Nana's analyst: today's scoreboard, freshness
- **Checkpoint:** DDL applies cleanly twice (idempotent DDL).

### Stage 3 — Streaming job  *(rubric: Apply, Apply/Create)*
- [x] `readStream` on the landing folder (file source, explicit schema, file-landed time from metadata)
- [x] Parse with **built-in functions only** (no Python UDFs): normalise types, timestamps, prices, categories
- [x] Split valid vs quarantine, keep the original line + reason
- [x] Watermark + late-data policy (threshold decided from the data, defended in an ADR)
- [x] `foreachBatch` → one PostgreSQL transaction: sentinel → insert events `RETURNING` → scoreboard increment → quarantine → manifest
- [x] Trigger interval chosen against the 30 s budget
- [x] ADRs: **001 writing to PostgreSQL**, **002 duplicate safety (raw + scoreboard)**, **003 late data**, **004 malformed rows** (later folded into `docs/reports/data_findings.md` §3; ADR-004 became the freshness alert, see Stage 10)
- **Checkpoint:** job runs continuously, picks up files as they land, numbers appear in PostgreSQL.
- **Result (run 1, 5-min feed, 2 CPU / 4 GiB):** 100 files, landed→queryable p50 4.9 s, p95 7.5 s, max 14.8 s, 0 over 30 s; strict reconciliation 7/7 PASS (`evidence/stage3/`).

### Stage 4 — Prove it  *(proof, not claims)*
- [x] `jobs/reconcile.py`: re-reads the landing folder independently and compares with the database (distinct event_ids, per-category counts, scoreboard = sum of raw)
- [x] **Re-upload test**: `--replay` → raw count and scoreboard **unchanged**
- [x] **Kill test** (rehearsal for Drill 1): `kill -9` mid-batch, restart, reconcile
- [x] Out-of-order / late file test
- [x] Measure landed→queryable per batch (p50/p95/max) → `docs/reports/latency_report.md`
- **Checkpoint:** before/after counts saved in `evidence/`, all equal.
- **Result:** re-upload, out-of-order/late, and three kill tests (before commit, after commit, kill -9) all reconcile 7/7; summary in `evidence/stage4/SUMMARY.md`; `docs/reports/latency_report.md` written; warm-up cut first-batch time 9.8 s → 2.9 s.

### Stage 5 — Freshness alert  *(rubric: Operations)*
- [x] `jobs/freshness_monitor.py` (own container): checks every N s whether landed→queryable > 30 s (or nothing committed while files are waiting)
- [x] Sends **email to Mailpit** on FIRE and on CLEAR; no repeat spam (re-notify interval)
- [x] Demo: pause the job → alert fires → resume → alert clears (screenshots of the inbox)
- [x] Defend threshold, check interval, repeat behaviour, who responds and their first step
- **Checkpoint:** two emails in Mailpit (FIRING, RESOLVED) from a real run.
- **Result:** FIRING 47 s after stop, RESOLVED 93 s after restart; flash pace max lag 19.8 s with 0 alerts; reminder cadence and no re-send after a monitor restart proven; reconcile 7/7 over 505 files. ADR-004; evidence in `evidence/stage5/`.

### Stage 6 — Runbook (before the drills!)  → `docs/operations/runbook.md`
- [x] Start/stop/check, healthy vs stuck, alert response, Drill 1 recovery, Drill 2 procedure, when a checkpoint may/may not be deleted
- **Checkpoint:** follow it cold from a clean shell.
- **Result:** `docs/operations/runbook.md` written and followed cold in PowerShell (`evidence/stage6/runbook_cold_run.txt`). Added: checkpoint guard (refuses to start when checkpoint and database disagree; 3 cases tested), `sql/rebuild_scoreboard.sql` (tested on a corrupted cell mid-feed), reconciler race fix (`--all` waits for catch-up). Found: folder listing 6.7–8.7 s at 540 files, input for Stage 7.
- ⚠️ The drills can happen at any moment, so this stage comes **before** the load test.

### Stage 7 — Load test + "Is Spark justified at this volume?" ADR
- [x] `tools/load_test.sh`: repeatable steps (today's rate → ×3 → ×3 + flash sale → beyond) recording asked-for rate, achieved rate, landed→queryable per step, CPU/mem
- [x] Build and run the **simpler design** (a plain Python poller writing the same tables) to give it a fair hearing
- [x] Find the breaking point or name the generator's ceiling
- [x] ADR-005 with the verdict and the volume at which the answer flips
- **Checkpoint:** results table + ADR whose verdict follows from the numbers.
- **Result:** `docs/reports/load_test_report.md` (14 steps; repeated in part and a 91-minute run on 18 Dec), `docs/decisions/ADR-005-is-spark-justified.md`: Spark holds 30 s to ×3, fails a ×3 flash sale (p95 29.7 s, 9 files late) and beyond (p95 300 s at ×40); bottleneck is file-source listing (to 112 s), not CPU; `cleanSource=archive` halves ×10, no help at ×40. Poller (same writer, identical rows at every step) p95 ≤ 10.4 s to ×40 at ~11% of one CPU, 32 MiB; on 19 Dec it held ×80 (p95 9.9 s) and broke at ×160 (loaded 1,669 of 4,320 events/s), giving ADR-005 a flip point of ~2,000 events/s. Verdict: Spark not justified at this volume. Also: Spark `wholetext` bug found and fixed (58,278 rows repaired, reconciler lineage check added); `docs/ARCHITECTURE.md` added.

### Stage 8 — Incident drills (instructor-timed) → `docs/operations/postmortem.md`
- [x] Drill 1: recover via runbook, reconcile, explain what was in flight
- [x] Drill 2: ship the scoreboard change deliberately (new checkpoint, rebuild history from the raw table, prove switch-over)
- [x] Blameless post-mortem: timeline from logs, detection time, impact, contributing factors, owned actions
- **Result:** `evidence/stage8/SUMMARY.md`, `docs/operations/postmortem.md`. Drill 1: killed 6 ms into batch 129's transaction, rolled back whole, replayed once; reconcile PASS (624 files, 64,729 events). Drill 2: unique shoppers/buyers shipped as v2 (new checkpoint, history rebuilt from raw, one-active-version guard refused a mistaken v1 start); switch-over unexplained events 0; reconcile PASS (706 files). Six gaps fixed (stale status, dead-vs-slow alert, re-read latency, active-version guard, view rollback, runbook timings). Attempt 1 of Drill 2 failed on CRLF line endings: recorded, not hidden.

### Stage 9 — Improvement + memo
- [x] One improvement: **checkout-drop warning per category** to the promotion owner (`docs/reports/improvement_checkout_watch.md`, `jobs/checkout_watch.py`, `sql/006_checkout_watch.sql`, service `checkout-watch`)
- [x] `docs/client/memo_to_nana.md`: one page, no tool names, yes/no on re-upload risk, right-sizing answer, what we couldn't verify
- **Result:** backtest at every minute of the real feed: 0 alerts (z alone would have fired 5 times; the size test held them). End to end on a recreated sale (23% → 9%): FIRING after 2 checks, RESOLVED after 3, both emails delivered. ~1.1 ms a check, 21 MiB. Found: the simulator re-sends identical events under the same cohort (3,008 rejected, 0 inserted).

### Stage 10 — Stretch: queue swap
- [x] Redpanda topic, `--sink kafka`, same job with a different source (`SOURCE=kafka`, new `jobs/common/kafka_source.py`), `--replay` onto the topic proven safe
- [x] ADR-006: offsets, consumer groups, partitions, retention, dated recommendation
- **Result:** `evidence/stage10/SUMMARY.md`. Same rows as the folder (7,771 of 7,771); replay 0 inserted; kill and lost-checkpoint recoveries reconcile 8/8; p95 6.9 s today, 7.9 s at ×10, 7.6 s at ×40 (folder + Spark: 108 s and 300 s). Not adopted before the fashion sale; re-decide 2027-03-01.
- Also: ADRs cut to the six major decisions (malformed rows → `docs/reports/data_findings.md` §3, checkout watch → `docs/reports/improvement_checkout_watch.md`); documents moved under `docs/` with an index of decisions.

### Final — Rubric walk-through
- [x] Every rubric row checked against an artefact in the repo; no secrets in git history (password searched in every commit, 18 Dec: none).

---

## 4. Evidence log

| Requirement / test | Command or method | Expected | Actual | Evidence | Status |
|---|---|---|---|---|---|
| Re-upload duplicate-safe | `--replay`, reconcile | counts unchanged | 3,843 rows re-sent: raw 7,830 → 7,830, purchases 225 → 225, scoreboard unchanged | `evidence/stage4/SUMMARY.md` | Done |
| Kill mid-batch | `kill -9`, restart, reconcile | counts exact | Drill 1: killed 6 ms into a transaction, batch replayed once, `RECONCILIATION PASS`; again with archiving on (18 Dec): PASS, C1-C8 | `evidence/stage8/SUMMARY.md`, `evidence/stage8/archive_switch_2026-12-18/` | Done |
| Freshness < 30 s | batch_log latency | p95 < 30 s | p95 7.5 s early in the day; with archiving, 91 min at today's rate: p95 12.4 s, 0 files over 30 s. A full day untested | `docs/reports/latency_report.md`, `docs/reports/load_test_report.md` | Done (full day open) |
| Alert fire/clear | pause job | 2 emails | FIRING at 46 s behind, RESOLVED after restart (down 2 min 43 s); silent through a normal flash sale | `evidence/stage5/demo_timeline.txt`, `evidence/stage5/alert_emails.txt` | Done |
