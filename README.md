# Kloud Kart live shopper activity: streaming pipeline

Kloud Kart's shop export drops a small CSV file of shopper events (views, cart adds, purchases) every ~3 seconds. This project turns that feed into a **live scoreboard per product category per minute** in PostgreSQL, queryable within **30 seconds** of each file landing. Re-uploads, crashes and restarts can never double-count. The project also covers an alert that tells a person when the numbers go stale, a runbook, two rehearsed incident drills, and a measured answer to "is Spark the right size for this?".

Built with Spark 4.1.3 Structured Streaming and PostgreSQL 16 in Docker, for the Module 5B lab (`course/`).

## Results at a glance
All measured on: streaming container **2 CPU / 4 GiB**; PostgreSQL 16 (unpinned); host i7-10510U (4 cores / 8 threads), 31 GB, Windows 11 + Docker Desktop (WSL2).

| Question | Answer | Evidence |
|---|---|---|
| Is data queryable within 30 s? | Yes in steady operation: p95 7.5 s, worst 14.8 s, 0 of 100 files over 30 s. Not during a restart (start-up ~90 s) | `latency_report.md` |
| Can a re-upload or restart double-count? | No. A re-uploaded afternoon (3,843 rows) left raw events, purchases and the scoreboard unchanged; three kill tests and two drills reconciled exactly | `evidence/stage4/SUMMARY.md`, `evidence/stage8/SUMMARY.md` |
| Does a stale scoreboard reach a person? | Yes: email alert fires after 2 checks over 30 s, reminds every 15 min, clears after 3 good checks; it stays silent through a normal flash sale | `decisions/ADR-005-freshness-alert.md`, `evidence/stage5/` |
| Does it survive traffic tripling? | Plain ×3: yes (p95 15.3 s). ×3 during a flash sale: no (p95 29.7 s, 9 of 180 files late) | `load_test_report.md` |
| Is Spark justified at this volume? | **No.** A plain Python poller with the same rules and writer held p95 ≤ 10.4 s up to ×40 today's volume, using ~11% of one CPU and 32 MiB; Spark's folder listing is its bottleneck | `decisions/ADR-006-is-spark-justified.md` |
| Incident drills | Drill 1 (killed mid-batch) and Drill 2 (checkpoint-breaking change shipped as a new version) both recovered with reconciliation `PASS` | `postmortem.md`, `evidence/stage8/SUMMARY.md` |
| Improvement: is anyone told when shoppers stop paying? | Yes: a checkout-drop warning per category to the promotion owner. 0 false alarms backtested on the real feed; fired and cleared on a recreated sale (23% → 9%); ~1 ms a check | `decisions/ADR-007-checkout-drop-watch.md`, `evidence/stage9/` |

## Prerequisites
- Docker Desktop with Compose v2 (tested: Docker Desktop on Windows 11, WSL2 backend)
- Python 3.10+ on the host, only to run the feed simulator and the small tools in `tools/` (standard library only)
- About 6 GB of free RAM for the containers

Versions are pinned by digest in `docker-compose.yml` and `spark/Dockerfile`: PostgreSQL 16.16, Spark 4.1.3 (Scala 2.13, Java 17, Python 3), Mailpit 1.31.3, Redpanda 26.2.3 (stretch only).

## Setup
Run every command from the repo root.
1. Copy `.env.example` to `.env` and fill in a password. **`.env` is git-ignored: never commit it, never paste its values anywhere.**
   ```powershell
   Copy-Item .env.example .env
   notepad .env
   ```
2. Build the Spark image and start the database and the Spark container:
   ```powershell
   docker compose build spark
   docker compose up -d db spark
   ```
3. Create the schema, the product catalogue and the views (all idempotent):
   ```powershell
   Get-Content sql\001_schema.sql, sql\002_seed_catalogue.sql, sql\003_views.sql, sql\004_scoreboard_v2.sql, sql\006_checkout_watch.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
   ```
4. Check the runtime is wired correctly (Spark, JDBC, psycopg, mounts):
   ```powershell
   docker compose exec -T spark spark-submit /opt/kloudkart/jobs/smoke_test.py
   ```
5. Start the alerting (inbox at http://localhost:8025) and the streaming job:
   ```powershell
   docker compose --profile alerts up -d mailpit freshness-monitor checkout-watch
   docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh start
   ```
6. Start the feed (the lab's simulator, run as shipped):
   ```powershell
   python event_generator.py --cohort Cohort_1 --out ./landing
   ```
7. Watch it work, then prove the numbers:
   ```powershell
   docker compose exec -T spark bash /opt/kloudkart/jobs/ops.sh status
   docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --all
   ```
   Expected: `process : running`, batches committing every few seconds, and `RECONCILIATION PASS`.

Day-to-day operation, alerts and recovery: **`runbook.md`** (written for an on-call teammate who has never seen the code).

## How it works
Full picture with a diagram: `ARCHITECTURE.md`. In short:
1. Spark watches `landing/` and reads each new file whole (one row per file), every 5 s.
2. Each line is parsed and validated. Bad rows go to `quarantine_events` with a reason; nothing is silently dropped (ADR-004).
3. Each batch is written to PostgreSQL in **one transaction**: raw events (`event_id` primary key, so duplicates are rejected), the scoreboard (updated only from the rows actually inserted), the file manifest and a batch ledger. A crash at any moment leaves either the whole batch or none of it (ADR-001, ADR-002).
4. Late events are always counted; a change to a minute more than 30 minutes old is logged (ADR-003).
5. A separate monitor emails on-call when data is more than 30 s behind (ADR-005).
6. Guards refuse to start the job if its checkpoint and the database disagree, or if it is not the active version after a cutover (`runbook.md` §6–7).

## Deliverables
| Brief asks for | File |
|---|---|
| Data diagnosis | `data_findings.md` |
| Streaming ingestion, freshness measured | `jobs/stream_events.py`, `latency_report.md` |
| Duplicate safety, late data, quarantine | `decisions/ADR-002…004`, `evidence/stage4/SUMMARY.md` |
| Freshness alert, fired and cleared | `jobs/freshness_monitor.py`, `decisions/ADR-005-freshness-alert.md`, `evidence/stage5/` |
| Load test + "Is Spark justified at this volume?" | `load_test_report.md`, `decisions/ADR-006-is-spark-justified.md` |
| Runbook, both drills, postmortem | `runbook.md`, `evidence/stage8/SUMMARY.md`, `postmortem.md` |
| Memo to Nana | `memo_to_nana.md` |
| One improvement beyond the brief | checkout-drop warning: `decisions/ADR-007-checkout-drop-watch.md`, `jobs/checkout_watch.py`, `sql/006_checkout_watch.sql`, `evidence/stage9/` |
| Stretch: queue swap ADR | not started (Stage 10) |

## Repository layout
```
.
├── README.md                this file
├── ARCHITECTURE.md          components, data flow, guarantees, diagram
├── LAB_PLAN.md              stage-by-stage plan and results
├── data_findings.md         Stage 1 diagnosis of the feed
├── latency_report.md        landed-to-queryable measurements
├── load_test_report.md      load steps, Spark vs simpler design
├── runbook.md               on-call operations and recovery
├── postmortem.md            Drill 1, blameless
├── memo_to_nana.md          one page for the Head of Operations
├── docker-compose.yml       services (adapted from the supplied file, see course/README.md)
├── event_generator.py       the lab's feed simulator (unmodified)
├── .env.example             settings template (copy to .env)
├── .gitattributes           LF line endings for everything the containers run
├── .gitignore
├── course/                  supplied brief and requirements register, with an index
├── decisions/               ADR-001 … ADR-007
├── evidence/                stage1, stage3 … stage9: logs, query output, SUMMARY files
├── jobs/                    runs inside the Spark container
│   ├── stream_events.py     the streaming job
│   ├── poller.py            the simpler design (plain Python), for ADR-006
│   ├── reconcile.py         independent re-read of every file vs the database
│   ├── freshness_monitor.py the freshness alert (data on-call)
│   ├── checkout_watch.py    the checkout-drop alert (promotion owner)
│   ├── compare_designs.py   proves two runs loaded identical data
│   ├── profile_feed.py      Stage 1 batch profiler
│   ├── smoke_test.py        runtime wiring check
│   ├── ops.sh               start / stop / kill / status / logs
│   └── common/              parsing.py (Spark), pyparse.py (plain Python), pg_sink.py (the writer)
├── spark/Dockerfile         Spark image (base pinned by digest)
├── sql/                     001–006 schema, views and the checkout watch; rebuild, snapshot and switch scripts
└── tools/                   host-side helpers: feed replay, load test, generator-log check, impact estimate
```
Not in Git, created at run time: `.env`, `landing/` (the feed), `checkpoints/` (Spark's progress), `logs/`.

## Assumptions
- Ghana time is UTC (no daylight saving), so "today" on the scoreboard is a UTC day.
- The feed simulator stands in for the real shop export. The cohort is `Cohort_1`.
- An event's identity is its `event_id`: two rows with the same id are the same event, whatever file they arrive in.
- Mailpit stands in for company email; in production the same SMTP settings point at the real server.

## Known limitations
- **Folder listing grows with the day.** Spark re-lists `landing/` every trigger: 10–28 s at ~650 files. A full trading day (~28,800 files) would break the 30 s promise. Fix before go-live: ADR-006 (move to the lightweight design, or archive processed files). Postmortem action 4.
- **Restart costs ~90 s of freshness** (Java start, warm-up, first listing). The alert fires during every restart.
- One machine, one run per load step: no repeated runs, so no error bars (`load_test_report.md`, caveats).
- The alerts reach a mailbox, not a phone (postmortem action 5).
- The checkout-drop warning has fired only on a recreated sale: the simulator's shoppers never change how often they buy. It flags falls of 40% or more, 9–13 min after they start (by calculation); milder falls are not flagged (ADR-007).
- Re-running the simulator under the same cohort re-sends the same events (same IDs), so it adds no new data: all 3,008 were rejected as duplicates (`evidence/stage9/same_cohort_rerun.txt`).
- The database runs as a single application user (`kloudkart`), not split into reader and writer roles.
