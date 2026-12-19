# Kloud Kart live shopper activity: streaming pipeline

Kloud Kart's shop export drops a small CSV file of shopper events (views, cart adds, purchases) every ~3 seconds. This project turns that feed into a **live scoreboard per product category per minute** in PostgreSQL, queryable within **30 seconds** of each file landing. Re-uploads, crashes and restarts can never double-count. The project also covers an alert that tells a person when the numbers go stale, a runbook, two rehearsed incident drills, and a measured answer to "is Spark the right size for this?".

Built with Spark 4.1.3 Structured Streaming and PostgreSQL 16 in Docker, for the Module 5B lab (`course/`).

## Results at a glance
All measured on: streaming container **2 CPU / 4 GiB**; PostgreSQL 16.16 (no CPU limit); host i7-10510U (4 cores / 8 threads), 31 GB, Windows 11 + Docker Desktop (WSL2).

| Question | Answer | Evidence |
|---|---|---|
| Is data queryable within 30 s? | Yes in steady operation: p95 7.5 s, worst 14.8 s, 0 of 100 files over 30 s (17 Dec, before archiving); with archiving on, p95 10.2 s over 15 min (19 Dec) and 12.4 s over 91 min on a busy laptop (18 Dec). Not during a restart: the job takes ~22-25 s to start, and files that land while it is down arrive late by the outage plus the start-up (49.8 s worst after a 27 s outage, 19 Dec; 40-70 s in the Stage 4 crash tests) | `docs/reports/latency_report.md` |
| Can a re-upload or restart double-count? | No. A re-uploaded afternoon (3,843 rows) left raw events, purchases and the scoreboard unchanged; three kill tests and two drills reconciled exactly | `evidence/stage4/SUMMARY.md`, `evidence/stage8/SUMMARY.md` |
| Does a stale scoreboard reach a person? | Yes: email alert fires after 2 checks over 30 s, reminds every 15 min, clears after 3 good checks; it stays silent through a normal flash sale | `docs/decisions/ADR-004-freshness-alert.md`, `evidence/stage5/` |
| Does it survive traffic tripling? | Plain ×3: only on a quiet machine (p95 15.3 s; 34.6 s and 21 of 180 files late when the laptop was busy). ×3 during a flash sale: no (p95 29.7 s, and 42.9 s in the repeat) | `docs/reports/load_test_report.md` |
| Is Spark justified at this volume? | **No.** A plain Python poller with the same rules and writer held p95 ≤ 10.4 s up to ×80 today's volume (2,161 events/s, ~12% of one CPU, under 60 MiB) and breaks at ×160; Spark's folder listing is its bottleneck | `docs/decisions/ADR-005-is-spark-justified.md` |
| Would a queue instead of the folder survive growth? | Yes: same job, `SOURCE=kafka`, ~60 changed lines; same rows as the folder; replay-safe; p95 7.6 s at ×40 (folder + Spark 300 s). Not adopted before the fashion sale; re-decide 2027-03-01 | `docs/decisions/ADR-006-queue-swap.md`, `evidence/stage10/SUMMARY.md` |
| Incident drills | Drill 1 (killed mid-batch) and Drill 2 (checkpoint-breaking change shipped as a new version) both recovered with reconciliation `PASS`; a Spark-side state change was also rehearsed (19 Dec): Spark refuses it loudly, and the new-version procedure works | `docs/operations/postmortem.md`, `evidence/stage8/SUMMARY.md` |
| Improvement: is anyone told when shoppers stop paying? | Yes: a checkout-drop warning per category to the promotion owner. 0 false alarms backtested on the real feed; fired and cleared on a recreated sale (23% → 9%); ~1 ms a check | `docs/reports/improvement_checkout_watch.md`, `evidence/stage9/` |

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
3. Create the schema, the product catalogue and the views (all idempotent). A fresh install starts on scoreboard v1; `sql/005_cutover_to_v2.sql` is not part of set-up, it is the Drill 2 switch-over (`docs/operations/runbook.md` §6):
   ```powershell
   Get-Content sql\001_schema.sql, sql\002_seed_catalogue.sql, sql\003_views.sql, sql\004_scoreboard_v2.sql, sql\006_checkout_watch.sql, sql\007_hardening.sql | docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1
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

Day-to-day operation, alerts and recovery: **`docs/operations/runbook.md`** (written for an on-call teammate who has never seen the code).

## How it works
Full picture with a diagram: `docs/ARCHITECTURE.md`. In short:
1. Spark watches `landing/` and reads each new file whole (one row per file), every 5 s.
2. Each line is parsed and validated. Bad rows go to `quarantine_events` with a reason; nothing is silently dropped (`docs/reports/data_findings.md` §3).
3. Each batch is written to PostgreSQL in **one transaction**: raw events (`event_id` primary key, so duplicates are rejected), the scoreboard (updated only from the rows actually inserted), the file manifest and a batch ledger. A crash at any moment leaves either the whole batch or none of it (ADR-001, ADR-002).
4. Late events are always counted; a change to a minute more than 30 minutes old is logged (ADR-003).
5. A separate monitor emails on-call when data is more than 30 s behind (ADR-004).
6. Guards refuse to start the job if its checkpoint and the database disagree, or if it is not the active version after a cutover (`docs/operations/runbook.md` §6–7).

## Deliverables
The six major decisions, one line each: `docs/decisions/README.md`.

| Brief asks for | File |
|---|---|
| Data diagnosis | `docs/reports/data_findings.md` |
| Streaming ingestion, freshness measured | `jobs/stream_events.py`, `docs/reports/latency_report.md` |
| Duplicate safety, late data, quarantine | `docs/decisions/ADR-002-duplicate-safety.md`, `ADR-003-late-data.md`, `docs/reports/data_findings.md` §3, `evidence/stage4/SUMMARY.md` |
| Freshness alert, fired and cleared | `jobs/freshness_monitor.py`, `docs/decisions/ADR-004-freshness-alert.md`, `evidence/stage5/` |
| Load test + "Is Spark justified at this volume?" | `docs/reports/load_test_report.md`, `docs/decisions/ADR-005-is-spark-justified.md` |
| Runbook, both drills, postmortem | `docs/operations/runbook.md`, `evidence/stage8/SUMMARY.md`, `docs/operations/postmortem.md` |
| Memo to Nana | `docs/client/memo_to_nana.md` |
| One improvement beyond the brief | checkout-drop warning: `docs/reports/improvement_checkout_watch.md`, `jobs/checkout_watch.py`, `sql/006_checkout_watch.sql`, `evidence/stage9/` |
| Stretch: queue swap ADR | `docs/decisions/ADR-006-queue-swap.md`, `jobs/common/kafka_source.py`, `evidence/stage10/SUMMARY.md` |

## Tests
```powershell
python -m unittest discover -s tests -v                       # 15 unit tests: rules, parsing, restart policy (no containers)
docker compose cp tests/spark_parity_check.py spark:/tmp/spark_parity_check.py
docker compose exec -T spark spark-submit /tmp/spark_parity_check.py 300   # Spark and Python parsers agree, line for line
bash tests/run_db_integration.sh                               # the writer on a scratch database (Git Bash)
docker compose cp tests/drill2_stateful_rehearsal.py spark:/tmp/drill2_stateful_rehearsal.py
docker compose exec -T spark spark-submit /tmp/drill2_stateful_rehearsal.py /opt/kloudkart/landing/_archive   # Drill 2 with Spark-side state, on /tmp only
```
Results of 2026-12-19: 15/15; parity 0 differences on 27,919 lines; integration 8/8 (`evidence/stage8/hardening_2026-12-19/`).

## Repository layout
```
.
├── README.md                     start here
├── docker-compose.yml            services (adapted from the supplied file, see course/README.md)
├── event_generator.py            the lab's feed simulator, unmodified (the brief and the compose file use this path)
├── .env.example                  settings template (copy to .env; never commit .env)
├── .gitattributes                LF line endings for everything the containers run
├── .gitignore
├── ruff.toml                     lint settings (`python -m ruff check .`; the supplied simulator is excluded)
├── docs/
│   ├── ARCHITECTURE.md           components, data flow, guarantees, diagram
│   ├── LAB_PLAN.md               stage-by-stage plan and results
│   ├── decisions/                ADR-001 … ADR-006: the six major decisions
│   ├── reports/                  data_findings, latency_report, load_test_report, improvement_checkout_watch
│   ├── operations/               runbook (on call), postmortem (Drill 1)
│   └── client/                   memo_to_nana (one page, business language)
├── course/                       supplied brief and requirements register, with an index
├── evidence/                     stage1, stage3 … stage10: logs, query output, SUMMARY files
├── jobs/                         runs inside the containers
│   ├── stream_events.py          the streaming job (folder or queue source)
│   ├── poller.py                 the simpler design (plain Python), for ADR-005
│   ├── reconcile.py              independent re-read of every file (landing/ and its archive, or the topic) vs the database; --day for one day
│   ├── freshness_monitor.py      the freshness alert (data on-call)
│   ├── checkout_watch.py         the checkout-drop alert (promotion owner)
│   ├── compare_designs.py        proves two runs loaded identical data
│   ├── profile_feed.py           Stage 1 batch profiler
│   ├── smoke_test.py             runtime wiring check
│   ├── ops.sh                    start / stop / kill / status / logs
│   └── common/                   parsing.py (Spark), pyparse.py (plain Python), rules.py (limits, restart policy), pg_sink.py (the writer), kafka_source.py (the queue)
├── spark/Dockerfile              Spark image (base pinned by digest)
├── sql/                          001–007 schema, views, checkout watch, hardening; rebuild, snapshot and switch scripts
├── tests/                        unit tests (host), Spark-vs-Python parity check, database integration test and the Spark-state Drill 2 rehearsal (containers)
└── tools/                        host-side helpers: feed replay, load test, topic dump, generator-log check, impact estimate
```
Not in Git, created at run time: `.env`, `landing/` (the feed; loaded files move to `landing/_archive/`), `checkpoints/` (Spark's progress), `logs/`.

## Assumptions
- Ghana time is UTC (no daylight saving), so "today" on the scoreboard is a UTC day.
- The feed simulator stands in for the real shop export. The cohort is `Cohort_1`.
- An event's identity is its `event_id`: two rows with the same id are the same event, whatever file they arrive in.
- Mailpit stands in for company email; in production the same SMTP settings point at the real server.

## Known limitations
- **Folder listing grows with the day.** Spark re-lists `landing/` every trigger: 10–28 s at ~650 files. A full trading day (~28,800 files) would break the 30 s promise. **Fixed 2026-12-18:** the live job now archives each loaded file (`CLEAN_SOURCE=archive`), so the folder stays small. Tested: 91 minutes and 1,800 files at today's rate, 0 late, p95 12.4 s (`docs/reports/load_test_report.md`, long run); a kill mid-batch with archiving on reconciled exactly (`evidence/stage8/archive_switch_2026-12-18/`). A full day (~28,800 files) is still untested. Postmortem action 4.
- **A restart takes ~22-25 s to start** (Java start and warm-up; 86-91 s before archiving, when the first listing covered the whole day's folder). Files that land while the job is down wait for the outage plus the start-up: 49.8 s worst after a 27 s outage on 19 December. The alert can fire during a restart.
- One machine. The deciding load steps were run twice; ×10-×40 once; the poller's ×80 and ×160 once. Spark's results varied a lot between a quiet and a busy laptop (`docs/reports/load_test_report.md`, repeat run).
- The alerts reach a mailbox, not a phone (postmortem action 5).
- The freshness monitor runs on the same laptop: if the laptop or Docker Desktop is off, nothing alerts (ADR-004, limits; seen on 2026-12-17, about 21 hours down).
- The checkout-drop warning has fired only on a recreated sale: the simulator's shoppers never change how often they buy. It flags falls of 40% or more, 9–13 min after they start (by calculation); milder falls are not flagged (`docs/reports/improvement_checkout_watch.md`).
- Re-running the simulator under the same cohort re-sends the same events (same IDs), so it adds no new data: all 3,008 were rejected as duplicates (`evidence/stage9/same_cohort_rerun.txt`).
- The database runs as a single application user (`kloudkart`), not split into reader and writer roles.
- No database backup is taken. Once processed files are archived or deleted, PostgreSQL holds the only copy of the events; a nightly `pg_dump` to other storage is needed before go-live.
- Log files (`logs/`) are appended to and never rotated; the freshness monitor adds a line every 10 s.
