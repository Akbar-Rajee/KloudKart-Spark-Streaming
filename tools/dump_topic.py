"""
dump_topic.py - copy every message on a topic to a JSON-lines file, for the
reconciler's --topic-dump mode (ADR-006). Runs on the host, where the generator's
kafka-python package is installed:

    python tools/dump_topic.py --bootstrap localhost:19092 --topic shopper-events --out logs/topic_dump.jsonl

Reads from the beginning of every partition to the end offsets as of the start,
with no consumer group: it commits nothing and does not move any reader's
position. One line per message: topic, partition, offset, timestamp_ms, key,
batch_file, value.
"""
import argparse
import json
import sys
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
ap.add_argument("--bootstrap", default="localhost:19092")
ap.add_argument("--topic", default="shopper-events")
ap.add_argument("--out", type=Path, default=Path("logs/topic_dump.jsonl"))
args = ap.parse_args()

consumer = KafkaConsumer(bootstrap_servers=args.bootstrap.split(","), group_id=None,
                         enable_auto_commit=False, consumer_timeout_ms=10000)
parts = [TopicPartition(args.topic, p) for p in sorted(consumer.partitions_for_topic(args.topic) or [])]
if not parts:
    sys.exit(f"topic {args.topic} not found")
consumer.assign(parts)
consumer.seek_to_beginning(*parts)
end = consumer.end_offsets(parts)                 # stop here: a fixed snapshot of the topic

n, done = 0, {tp for tp in parts if end[tp] == 0}
tmp = args.out.with_suffix(".tmp")
with tmp.open("w", encoding="utf-8", newline="\n") as fh:
    while len(done) < len(parts):
        batch = consumer.poll(timeout_ms=5000)
        if not batch:
            sys.exit(f"no progress reading {args.topic}: broker down?")
        for tp, msgs in batch.items():
            for m in msgs:
                if m.offset >= end[tp]:
                    done.add(tp)
                    continue
                headers = dict(m.headers or [])
                fh.write(json.dumps({
                    "topic": m.topic, "partition": m.partition, "offset": m.offset,
                    "timestamp_ms": m.timestamp, "key": m.key.decode("utf-8") if m.key else None,
                    "batch_file": headers["batch_file"].decode("utf-8") if "batch_file" in headers else None,
                    "value": m.value.decode("utf-8")}) + "\n")
                n += 1
                if m.offset + 1 >= end[tp]:
                    done.add(tp)
tmp.replace(args.out)                             # temp file + rename: never a half-written dump
print(f"{n} messages from {len(parts)} partitions -> {args.out}  "
      f"(end offsets {[end[tp] for tp in parts]})")
