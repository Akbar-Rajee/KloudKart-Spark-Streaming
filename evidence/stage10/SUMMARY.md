# Stage 10 evidence: swapping the folder for a queue

2026-12-17. Decision and reasoning: `docs/decisions/ADR-006-queue-swap.md`.

| | |
|---|---|
| **Set-up** | Broker: Redpanda 26.2.3 (single node), topic `shopper-events` with 3 partitions, 1 replica, 7-day retention, daily segments (`topic_config.txt`) |
| **Job** | the same `stream_events.py` with `SOURCE=kafka`, as query `shopper_events_kafka` (later `shopper_events_kafka_b`) |
| **Database** | its own, `kloudkart_kafka`, all of `sql/001`–`006`, so the proof is not mixed with the folder data |
| **Feed** | `event_generator.py --sink kafka`, run as shipped (`Cohort_1`) |
| **Machine** | Spark container 2 CPU / 4 GiB; broker 1 CPU / 1.5 GiB; PostgreSQL 16.16; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2) |

| Test | Result | File |
|---|---|---|
| Same job reads the topic | 99 producer batches, 7,936 messages; reconcile **8/8 pass**, every message read once | `feed_normal.log`, `reconcile_after_feed.json` |
| Freshness on the queue (today's rate) | p50 4.9 s, **p95 6.9 s**, max 7.9 s, 0 over 30 s; Spark's "what is new?" step 6 ms (folder: 10–28 s) | `latency_queue.txt` |
| Same rows as the folder pipeline | **7,771 of 7,771** events identical in every stored column (event time and lineage excepted) | `parity_with_folder.txt` |
| Re-upload onto the topic (`--replay --sink kafka`) | 3,812 messages: **0 inserted, 3,784 duplicates rejected**; raw, purchases, value and scoreboard unchanged; reconcile 8/8 | `replay_onto_topic.txt`, `reconcile_after_replay.json` |
| `kill -9` mid-feed, restart by the runbook | batch 75 re-read its recorded range (166 messages) once; 15,096 messages = 15,096 lines committed; 0 broker consumer groups | `kill_and_resume.txt` |
| Checkpoint lost | guard **refused** the start; a new query name re-read all 15,096 retained messages in one 10 s batch, 0 inserted; reconcile 8/8 | `lost_checkpoint.txt` |
| ×10 (266 events/s achieved) | **p95 7.9 s**, 0 of 405 late (folder + Spark: p95 108 s) | `load_x10_queue.txt` |
| ×40 (1,064 events/s achieved) | **p95 7.6 s**, 0 of 1,613 late; Spark 58% CPU, 1.3 GiB; broker 7%, 0.2 GiB (folder + Spark: p95 300 s) | `load_x40_queue.txt` |

Left in place for a demo: the topic (broker stopped; start it with `docker compose --profile kafka up -d redpanda`), the database `kloudkart_kafka`, and the moved-aside checkpoint `checkpoints/shopper_events_kafka.lost_stage10`. The live job was restored to `shopper_events_v2` on the folder afterwards.
