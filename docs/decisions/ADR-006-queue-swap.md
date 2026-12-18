# ADR-006: Swapping the folder for a queue

| | |
|---|---|
| **Status** | Accepted, 2026-12-17 (stretch) |
| **Decision** | The swap is built and proven, but **not adopted before the fashion sale**. Re-decide on **2027-03-01**; adopt the queue once the shop export can publish to it *and* a trigger below is true. |
| **Evidence** | `evidence/stage10/` (queue run, parity with the folder, replay, kill and resume, lost checkpoint, ×10 and ×40 load) |
| **Measured on** | Spark container 2 CPU / 4 GiB; broker (Redpanda 26.2.3, single node) 1 CPU / 1.5 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

## Context
Nana does not need a queue today, but she has paid for rework before and wants to know what a swap would really cost. The simulator can publish the same feed to a Kafka-API topic: one message per row, key = `session_id`, value = the CSV line, header `batch_file` = the file name the batch would have had. Topic `shopper-events`: 3 partitions, 1 replica, retention 7 days, segments rolled daily.

## Decision

### What changed in the code, and what did not
| Changed | Size |
|---|---|
| New source `jobs/common/kafka_source.py`: turns messages into the same four columns the folder source produces (`source_file` ← `batch_file`, `landed_at` ← message timestamp, `line_no` ← offset, `raw_line` ← value) | 51 lines, new file |
| `jobs/stream_events.py`: pass a minimum row width of 12 when `SOURCE=kafka`; guard message wording | 4 lines |
| `jobs/common/parsing.py`: optional width floor in `classify_lines` | 6 lines |
| `jobs/reconcile.py --topic-dump`, `tools/dump_topic.py`: reconcile against the topic instead of the folder | ~50 + 58 lines (proof tooling) |

**Unchanged:** every table, the writer and its three duplicate guards (ADR-002), late-data handling (ADR-003), the scoreboard, the checkpoint guard and active-version guard, the checkout watch, and the folder mode itself. The swap is one setting: `SOURCE=kafka`.

**Why the width floor:** the queue has no header line, and one producer batch is spread over 3 partitions and can be split across micro-batches. Without a floor, a split part holding only a truncated row would set the width it is judged against, and pass. With it, all 17 truncated rows in the run were caught (`reconcile_after_feed.json`, C2).

### Where the job's position is recorded
- **In Spark's checkpoint, not in the broker.** `checkpoints/<query>/offsets/N` holds the end offset per partition for batch N; `commits/N` says it finished. Spark does not commit offsets to a consumer group: `rpk group list` showed **0 groups** before and after a restart (`kill_and_resume.txt`).
- **Restart:** killed with `kill -9` mid-feed. `offsets/75` was written, `commits/75` was not; after `ops start` batch 75 re-read exactly its recorded range (166 messages) and the backlog followed in batch 76. Reconcile: **15,096 messages on the topic = 15,096 lines in committed batches**, all 8 checks pass.
- **Checkpoint lost:** the checkpoint guard refused to start (`lost_checkpoint.txt`). This matters more on a queue than on a folder. A fresh checkpoint under the same name numbers batches from 0 again, and the batch ledger would skip batches 0–80 as "already committed", losing new messages. Recovery (runbook §7) is a new query name: it starts at `startingOffsets=earliest`, re-reads everything the broker still holds (**15,096 messages in one 10 s batch, 0 inserted**), and continues. `latest` would silently skip whatever arrived while the job was down, so it is not used.
- **If a broker consumer group did own the position** (the plain-Python poller on a queue would use one), commit the offset only **after** the database transaction. A crash then means at-least-once delivery, which `event_id` makes harmless.

### Partitions: ordering and scaling
- **Ordering** holds only within a partition. With key = `session_id`, one shopper's events stay in order; across sessions there is none. The pipeline needs none: inserts are keyed by `event_id`, and each minute's counts are sums, so order does not change a total.
- **One edge:** for the rare id re-sent with *different* content (`data_findings.md` F4, 0.4%), "first seen" means first in micro-batch order. The re-send arrives 0.1–16 min later, so the original wins, as with files.
- **Scaling:** partitions cap parallel readers: one Spark task, or one group consumer, per partition. Three partitions on 2 CPUs were not the limit at ×40. Adding partitions later remaps keys, so a session's order breaks once during the change. Set the count once, for the most readers expected (not measured beyond 3 here).

### Retention and recovery
- **7 days** (`retention.ms`), deleted one closed segment at a time. Segments roll daily (`segment.ms`): the default of 14 days would have kept data up to ~3 weeks and made the setting misleading.
- **Retention is the replay window.** A lost checkpoint, a new version (Drill 2) or a bug fix can re-read only what the broker still holds. Down longer than 7 days: `failOnDataLoss=true` stops the job with an error rather than skipping silently, and the gap must come from the shop's own export.
- **History does not depend on it:** Drill 2's rebuild reads the raw table, not the topic.
- **Size:** ~180 bytes a message. That is ~420 MB a day at today's 27 events/s, 2.9 GB for 7 days, ~9 GB at triple volume.

## Evidence
| Step (rate asked → achieved) | Folder + Spark (`load_test_report.md`) | **Queue + Spark** | Folder + poller (ADR-005) |
|---|---|---|---|
| Today (live generator, 99 batches) | p95 8.1 s | **p95 6.9 s**, max 7.9 s, 0 over 30 s | p95 5.9 s |
| ×10 (270 → 266 events/s, 405 batches) | p95 108 s, 372 of 400 late | **p95 7.9 s**, max 11.6 s, 0 late | p95 6.7 s |
| ×40 (1,081 → 1,064 events/s, 1,613 batches) | p95 300 s, 1,182 of 1,200 late | **p95 7.6 s**, max 9.1 s, 0 late | p95 10.4 s |

- **Cost at ×40:** Spark 58% CPU average, 1.3 GiB; broker 7% CPU, 0.2 GiB; database 13% CPU.
- **Spark's "what is new?" step (`latestOffset`):** 6 ms median, against 10–28 s listing the folder.
- **Why it holds:** the queue removes Spark's bottleneck, folder listing (ADR-005).
- **Same data:** all 7,771 events from the queue run match the folder pipeline's rows, column for column (`parity_with_folder.txt`).
- **Re-upload onto the topic** (`--replay --sink kafka`, 49 files, 3,812 messages): **0 inserted, 3,784 duplicates rejected**; raw events, purchases, sales value and every scoreboard total unchanged; reconcile pass (`replay_onto_topic.txt`).

## Alternatives considered
| Option | Why not now |
|---|---|
| **Swap now** | It needs the web team's export to publish to the topic (the simulator can; the real export is unverified), plus a broker to run, monitor and back up. One node with one replica is a new single point of failure. Five weeks before the fashion sale, that is new risk for no gain the poller does not give. |
| **Stay on the folder with Spark** | Without archiving, listing cost broke the 30 s promise within a trading day; with archiving (on since 18 Dec) it held for 91 minutes at today's rate, but a full day is untested and ×3 flash still fails (ADR-005). Workable today, not the go-live recommendation. |
| **Folder + plain poller** (ADR-005) | **Chosen for the fashion sale.** It already meets the target to ×40 with the least to operate. |
| **Queue + plain poller** | Viable later; it would need a consumer group and commit-after-write, as above. |

## Consequences
- **Adopt the queue when the shop export can publish to it, and one of these holds:**
  - a second system needs the same events (Finance, marketing, the checkout watch reading raw events);
  - sustained volume beyond what the poller was measured at (~1,000 events/s);
  - a week of replayable history is wanted independent of files.
- **Re-decide on 2027-03-01**, after the fashion sale, with a month of real traffic. By then the tripling expected within the year will have started to show.
- **What the swap would cost then:**
  - no rework of tables, rules, guards or scoreboard (measured above);
  - a 3-node broker for redundancy;
  - a lag-based freshness signal: the monitor's "oldest waiting file" has no folder to watch, so it becomes broker end offset minus the checkpoint's offset;
  - two runbook sections: broker down, and retention exceeded.
- **The proof tooling stays:** the reconciler's `--topic-dump` mode checks every message was read exactly once.
