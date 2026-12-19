# Architecture: Kloud Kart live shopper events

One promise: a shopper event is **queryable in PostgreSQL within 30 seconds** of its file landing, counted **exactly once**, with late and broken rows handled, not lost.

```mermaid
flowchart TB
    shop["Shop export<br/>CSV file every ~3 s"] --> landing["Landing folder<br/>landing/events_*.csv"]

    subgraph spark ["Spark container: 2 CPU / 4 GiB"]
        direction TB
        src["File source<br/>new files every 5 s"] --> parse["Parse + quarantine<br/>common/parsing.py"]
        parse --> sink["One DB transaction per batch<br/>common/pg_sink.py"]
    end

    landing --> src
    src <--> ckpt[("Checkpoint<br/>checkpoints/: files done")]

    subgraph pg ["PostgreSQL 16: schema kloudkart"]
        raw[("shopper_events<br/>raw, one row per event")]
        sb[("scoreboard_minute_v2 (live)<br/>minute x category<br/>+ scoreboard_sessions_v2")]
        side[("quarantine_events<br/>batch_log, file_manifest<br/>scoreboard_late_arrivals<br/>active_version")]
        views["Views: v_scoreboard_minute / today<br/>v_batch_latency, v_file_latency<br/>v_checkout_watch"]
    end

    sink --> raw & sb & side
    raw & sb --> views --> analyst["Nana's analyst<br/>live scoreboard"]

    monitor["Freshness monitor<br/>own container, every 10 s"] -. reads .-> landing
    monitor -. reads .-> side
    monitor -- "FIRING / RESOLVED" --> mail["Email to data on-call<br/>(Mailpit in the lab)"]

    watch["Checkout-drop watch<br/>own container, every 60 s"] -. reads .-> views
    watch -- "CHECKOUT DROP / RESOLVED" --> promo["Email to promotion owner<br/>(Mailpit in the lab)"]

    ops["Ops: ops.sh, reconcile.py,<br/>rebuild_scoreboard.sql, docs/operations/runbook.md"] -.-> spark
    ops -.-> pg
```

## The parts
| Part | What it is | Key decisions (ADR) |
|---|---|---|
| **Shop export** | Writes one CSV file every ~3 s into `landing/`; usually by atomic rename, 2% by plain copy | Outside our control; run as shipped |
| **Streaming job** `jobs/stream_events.py` | Spark 4.1.3 Structured Streaming, local mode. File source (`wholetext`, `maxFilesPerTrigger` 500), 5 s trigger, `foreachBatch` | Supervisor with auto-restart, graceful stop, heartbeat; warm-up before listening; **checkpoint guard** refuses to start if checkpoint and database disagree |
| **Parsing** `jobs/common/parsing.py` | Built-in Spark functions only (no UDFs). Four timestamp formats, pesewas → GHS, spelling variants, product catalogue decides category | `docs/reports/data_findings.md` §3: quarantine rows we cannot trust; keep-and-flag damaged side fields |
| **Writer** `jobs/common/pg_sink.py` | psycopg 3, COPY into temp tables, one set-based merge, **one transaction per batch** | ADR-001 (why psycopg + COPY), ADR-002: **three duplicate guards**: batch sentinel, `event_id` primary key, scoreboard updated only from newly inserted rows |
| **Checkpoint** `checkpoints/<query>/` | Spark's record of which files are done | Never deleted to "fix" a crash (runbook §7) |
| **PostgreSQL** | Raw events (source of truth), scoreboard (summary), quarantine, batch and file logs, late-arrival log, analyst views | ADR-003: late events always counted in their own minute; a minute is "settled" after 30 min, and changes after that are logged |
| **Freshness monitor** `jobs/freshness_monitor.py` | Separate container; lag = worst of (oldest unloaded file, worst recent batch) | ADR-004: 30 s threshold, 10 s checks, fire after 2, clear after 3, remind every 15 min |
| **Checkout-drop watch** `jobs/checkout_watch.py` + `sql/006_checkout_watch.sql` | Separate container; per category, cart-to-purchase rate over the last 15 min vs the 2 h before | `docs/reports/improvement_checkout_watch.md`: alert only when the fall is large (≥ 40%) **and** not chance (z ≤ −3); same fire/clear rules as ADR-004; to the promotion owner |
| **Versions** `active_version` table | Which query name and scoreboard version may write. v1 = counts; v2 (live since Drill 2) adds distinct shoppers and buyers | The job refuses to start as any other version; `ops` and `reconcile` follow it (runbook §6) |
| **Ops** | `ops.sh` (start/stop/kill/status/logs), `reconcile.py` (independent re-read of every file, in `landing/` and its archive, vs the DB, 8 checks; `--day` checks one day's files only), `rebuild_scoreboard.sql` / `rebuild_scoreboard_v2.sql` | `docs/operations/runbook.md` |

## How a file flows (one micro-batch)
1. The shop's export finishes writing `events_000123_….csv` in `landing/`.
2. Within ≤ 5 s Spark's trigger fires, lists the folder, takes the new files (whole files, never half a file), records them in `offsets/`.
3. `foreachBatch` splits lines, parses, joins the catalogue, separates good rows from quarantined ones (all inside Spark).
4. `pg_sink` opens **one transaction**: claim `batch_log` row → COPY → insert new events (`ON CONFLICT DO NOTHING RETURNING`) → add only those to the scoreboard → log late-minute changes → quarantine → file manifest → batch metrics → **COMMIT**.
5. Spark writes `commits/<batch>`. If the job dies anywhere in 1–5, a restart replays the batch and the guards make the replay harmless (proven: `evidence/stage4/SUMMARY.md`).
6. On a later trigger, Spark moves the committed file to `landing/_archive/opt/kloudkart/landing/` (`CLEAN_SOURCE=archive`, on since 2026-12-18), so the folder it lists stays small all day. Only committed files are moved; reconciliation check C8 proves it.
7. The analyst's next query of `v_scoreboard_today` includes the file. Healthy p95: 7.5 s (`docs/reports/latency_report.md`).

## Guarantees and how they are proven
| Guarantee | Mechanism | Proof |
|---|---|---|
| Exactly-once in effect | 3 guards in one transaction | Kill tests before/after commit, `kill -9` mid-feed, re-upload of 50 files: totals unchanged, reconcile 7/7 |
| Nothing silently lost | Quarantine with reason; late data never dropped; checkpoint guard | Reconcile C1–C8 (incl. source line of every event; C8: no file archived before it was loaded); guard tests |
| ≤ 30 s fresh | Micro-batches every 5 s | `docs/reports/latency_report.md`; load test `evidence/stage7` |
| Someone is told when it breaks | Freshness monitor → email | Fired and cleared on real outages (`evidence/stage5`, Drill 1) |
| One writer at a time | `active_version` + start-up guard | Mistaken v1 start refused after the cutover (`evidence/stage8/drill2_04_active_version_guard.txt`) |
| The business is told when buyers stop paying | Checkout-drop watch → email | 0 false alarms backtested on the real feed; fired and cleared on a recreated sale (`evidence/stage9`) |
| One bad line cannot stop the pipeline | Everything the database would refuse is decided by the parser first (`jobs/common/rules.py`: NUL, quantity, price, catalogue category) | Spark-vs-Python parity on 27,919 lines; scratch-database integration test (`tests/`) |
| A version that is no longer active writes nothing | Each batch re-reads `active_version` `FOR SHARE`; a switch waits for the batch in flight | Integration test checks 5 and 6 |
| A failure that repeats ends cleanly, with a reason | Restart policy: back-off 5-60 s, stop after 6 failures in a row with no progress (or 10 in 10 min) | Unit tests (`tests/test_rules.py`) |
| Brief database outages are ridden out | Every database call retried with back-off; dead connection noticed in ~25 s (keepalives) | Integration test check 8 (connection killed between batches) |
| The watchdogs are watched | Health checks on the alert services' logs; a full disk no longer stops them | `docker compose ps` shows `healthy` / `unhealthy` |

**Robustness review, 2026-12-18.** An independent read of the code listed 14 failure modes; all are handled as above or in the runbook (section 8b). Efficiency changes from the same review: the quarantine hash is computed only for the ~1 % of lines that need one, one database round trip per batch fewer, staging tables created once per connection instead of three per batch, and BRIN indexes for the one-day check and the freshness monitor (`sql/007_hardening.sql`).

## Alternatives built or planned
- **Plain-Python poller** (`jobs/poller.py`): same parsing rules, same writer, no Spark. Proven to load identical rows; measured against Spark in the load test (ADR-005).
- **Kafka/Redpanda queue** instead of a folder (ADR-006): built and proven with the same job (`SOURCE=kafka`, `jobs/common/kafka_source.py`); position kept in the Spark checkpoint; not adopted before the fashion sale.
