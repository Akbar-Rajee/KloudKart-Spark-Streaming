# ADR-001: How the streaming job writes to PostgreSQL

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 |
| **Decision** | Each micro-batch is written by psycopg in **one PostgreSQL transaction** (COPY into temp tables, one set-based merge), not by Spark's JDBC writer. |
| **Evidence** | `evidence/stage3/`, `evidence/stage4/` (kill tests before and after commit; ~20 ms database time per batch) |
| **Measured on** | Spark container 2 CPU / 4 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
PostgreSQL is Kloud Kart's analytics database and is not changing. Each micro-batch has to land raw events, quarantined lines and scoreboard increments **so they can be queried within 30 s of the file landing**, and **without ever counting an event twice** (ADR-002). Spark's built-in JDBC writer can only `INSERT` or overwrite: it cannot express `INSERT … ON CONFLICT … RETURNING`, and it writes each partition in its own transaction. Measured batch size (Stage 1): 40–283 rows per file, 1–4 files per 5 s trigger at today's volume; up to a few thousand rows per batch under load.

## Decision
Inside `foreachBatch`, the driver collects the parsed batch and writes it through **psycopg in one transaction** (`jobs/common/pg_sink.py`):

1. `INSERT INTO batch_log … ON CONFLICT DO NOTHING RETURNING` — claim the batch (sentinel); if already present, roll back and skip.
2. `COPY` events, quarantine lines and file stats into **transaction-local temp tables** (`ON COMMIT DROP`).
3. One set-based statement: `INSERT … SELECT DISTINCT ON (event_id) … ON CONFLICT (event_id) DO NOTHING RETURNING …`, whose returned rows are aggregated and upserted into `scoreboard_minute`.
4. Quarantine (`ON CONFLICT (line_hash) DO NOTHING`), file manifest, batch metrics; `COMMIT`.

Supporting choices:
- **Connection reused** across batches, `statement_timeout = 60 s` (a stuck database fails loudly), up to 5 retries with backoff on transient errors (connection loss, deadlock, serialization). This is safe because a failed transaction leaves nothing behind.
- **Crash = restart from checkpoint.** A supervisor loop restarts the query with back-off (5-60 s) and gives up after 6 failures in a row with no batch committed, or 10 in 10 minutes (changed 18 December from 20 in 10 minutes; `jobs/common/rules.py`), so a database blip does not need a human and a failure that repeats ends with its reason.
- **Logs and status in `logs/`, not in `checkpoints/`** (one mount added to the provided `docker-compose.yml`), so deleting a checkpoint during an incident never deletes the evidence.
- Credentials only from environment variables injected from the git-ignored `.env`.

## Alternatives considered
| Option | Why not |
|---|---|
| Spark JDBC `df.write.jdbc(mode="append")` | Cannot do `ON CONFLICT`; one transaction per partition, so a crash can leave half a batch; a re-run duplicates everything. |
| JDBC append into a staging table per batch, then a SQL merge | Two-phase (staging rows survive a crash and need cleanup keyed by batch); more moving parts. **This is the flip-point design** if batches grow too large to collect on the driver. |
| Row-by-row `INSERT` from the driver | Thousands of round trips per batch; measured cost would grow with volume. `COPY` is one round trip per table. |
| Write from executors (`foreachPartition`) | Several connections and transactions per batch, so the batch is no longer atomic and the scoreboard cannot be updated in the same transaction. |

## Consequences
- **Good:** atomic per batch. Measured database time is **~20 ms per batch** (Stage 3 run: `total_s − spark_s`), so almost all of the 30 s budget remains for Spark and the trigger wait.
- **Cost:** the batch passes through the driver's memory. At ~300 bytes a row, 100,000 rows is ~30 MB against a 2 GB driver, so the limit is far above any measured batch. `MAX_FILES_PER_TRIGGER=500` bounds a catch-up batch after downtime (500 files × ≤283 rows ≈ 140,000 rows).
- **Flip point:** if a single batch regularly exceeds ~500,000 rows, switch to the staging-table alternative.
- **If wrong:** a too-large batch would fail with a driver out-of-memory error. The query restarts from its checkpoint, no data is lost, and the fix is a lower `MAX_FILES_PER_TRIGGER`.
- This decision needed one change to a provided file (`docker-compose.yml`: the `./logs` mount). Later decisions changed it further (alert services, digest-pinned images, archiving; listed in `course/README.md`); the generator runs as shipped.
