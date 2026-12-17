# ADR-002: Keeping raw events AND scoreboard counts duplicate-safe

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 |
| **Decision** | Three guards inside that one transaction: a **batch ledger**, **`event_id` as primary key** (`ON CONFLICT DO NOTHING`), and a **scoreboard updated only from rows actually inserted**. |
| **Evidence** | `evidence/stage4/SUMMARY.md` (re-upload, three kill tests, reconcile 7/7); `evidence/stage8/`, `evidence/stage10/` (drills, queue replay) |
| **Measured on** | Spark container 2 CPU / 4 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
Nana's top fear is counting twice: a day's purchases must match Finance exactly. Duplicates reach us in four distinct ways (docs/reports/data_findings.md):

| Source of duplicates | What Spark sees | Size |
|---|---|---|
| Same row twice inside a file | Same file | 220 rows / 20 min |
| Event re-sent later with the same `event_id`, different content | A new file | 130 rows / 20 min |
| **Afternoon re-upload under new file names** (last month's outage) | **New files** | +50% of the afternoon |
| Spark replays a batch after a crash (`foreachBatch` is at-least-once) | Same `batch_id` | Any batch in flight |

Spark's checkpoint only remembers **file names**, so it is blind to the middle two. Its built-in deduplication (`dropDuplicatesWithinWatermark`) only remembers ids for the length of the watermark, so it is blind to a re-upload hours later.

## Decision
Three guards in the database, all in the **same transaction** (ADR-001):

1. **Batch sentinel** `batch_log (query_name, batch_id)` — a replayed batch claims nothing and is skipped.
2. **Business key** `shopper_events.event_id PRIMARY KEY` + `ON CONFLICT DO NOTHING` — an event is stored once however many times and under whatever file name it arrives. First-seen wins (`DISTINCT ON … ORDER BY landed_at, source_file, line_no` within a batch; earlier batch across batches).
3. **Scoreboard from `RETURNING`** — the scoreboard is incremented only by rows the insert in guard 2 *actually* inserted. An event rejected as a duplicate contributes zero to every counter.

Quarantined lines are deduplicated by the SHA-256 of the raw line, so a re-uploaded bad line is recorded once.

**Proof, not claim:** `v_scoreboard_mismatch` compares the scoreboard with a `GROUP BY` over the raw table (zero rows = consistent), and `jobs/reconcile.py` independently re-reads the files and compares counts and values with the database.

### Why each guard is needed (they are not interchangeable)
- Without **1**: on a replay, guard 2 still stops duplicate events, but the batch's `batch_log`, manifest and metrics would be written twice and latency evidence corrupted. With guard 1 the replay costs one indexed lookup.
- Without **2**: a re-upload arrives in a new batch, so guard 1 cannot see it. Raw events +50%.
- Without **3** (scoreboard counts every incoming row): raw events stay correct, but **the scoreboard inflates by the re-upload**, exactly the failure Nana would see on a promotion afternoon.

## Alternatives considered
| Option | Why not |
|---|---|
| Spark stateful windowed aggregation for the scoreboard, written with complete/update mode | State is lost or must be rebuilt when the query changes (Drill 2); cannot recognise a re-upload hours later; double counts on re-upload. |
| `dropDuplicatesWithinWatermark(event_id)` in Spark | Only protects for the watermark duration (minutes); the outage re-upload is hours later. Adds state to the checkpoint for no correctness gain. |
| Deduplicate on content hash instead of `event_id` | Two genuine identical views (same session, product, second) would collapse; re-sends with *different* content (130 rows) would be counted twice. |
| Recompute the scoreboard from raw every minute (`GROUP BY` over today) | Correct, and the fallback rebuild path (Drill 2). As the live path, its cost grows with the day's volume and it competes with analyst queries; incremental upserts are constant cost. |

## Consequences
- **Plain answer for Nana: yes, safe.** Re-uploading a whole afternoon cannot change raw events or scoreboard counts, because both are keyed on the event's own id and the scoreboard only moves when a genuinely new event is stored.
- **Cost:** the primary-key index on `event_id` is checked on every insert (sub-millisecond; measured batch DB time ~20 ms). The table must not be partitioned by day (see `sql/001_schema.sql`).
- **If wrong** (an upstream system reused an `event_id` for a genuinely different event): the second event would be dropped silently. Mitigation: duplicates are counted per batch (`batch_log.duplicates`), and the diagnosis proved every conflicting re-send in this feed is a copy of another event.
- **Not covered:** an event re-sent with a *new* `event_id`. No key-based system can catch that; it would need content matching, which has the false-positive problem above.
