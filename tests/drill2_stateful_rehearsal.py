"""Drill 2 rehearsal with Spark-side state: what happens to an existing checkpoint
when a deploy adds or changes a stateful operator (runbook section 6, third row).

Runs inside the spark container on throwaway folders under /tmp only: it never
touches landing/, checkpoints/ or the database. Each phase restarts a query on
the SAME checkpoint, as a careless deploy would, and records what Spark did.

  A  v1, stateless (as shipped): reads 3 files, counts rows.
  B  same checkpoint, + withWatermark + dropDuplicates(event_id); one new file
     plus a re-upload of a file A already read (same event ids, new name).
  C  same checkpoint, dropDuplicates key changed to (event_id, session_id).
  D  the runbook's procedure: the B code under a NEW name (new checkpoint).
  E  D's checkpoint, which now holds working state, with the key changed as in C.

Usage (Git Bash, from the repo root):
  MSYS_NO_PATHCONV=1 docker compose exec -T spark \
      python3 /tmp/drill2_stateful_rehearsal.py /opt/kloudkart/landing/_archive
(after: docker compose cp tests/drill2_stateful_rehearsal.py spark:/tmp/)
"""
import glob
import json
import os
import re
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

SCHEMA = ("event_id STRING, event_time TIMESTAMP, session_id STRING, customer_id STRING, "
          "product_id STRING, category STRING, event_type STRING, quantity STRING, "
          "unit_price STRING, currency STRING, device STRING, city STRING")
FILES_NEEDED = 6     # 3 for v1, 1 new in B, 1 new in C, 1 new in E


def main(src_dir: str) -> None:
    files = sorted(glob.glob(os.path.join(src_dir, "**", "events_*.csv"), recursive=True))
    if len(files) < FILES_NEEDED:
        raise SystemExit(f"need at least {FILES_NEEDED} event files under {src_dir}, found {len(files)}")
    work = tempfile.mkdtemp(prefix="drill2_stateful_")
    landing, ckpt, ckpt_v2 = (os.path.join(work, d) for d in ("landing", "ckpt_v1", "ckpt_v2"))
    os.makedirs(landing)
    spark = (SparkSession.builder.master("local[2]").appName("drill2_stateful")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    results = {}

    def run(phase: str, stateful_keys, checkpoint: str) -> None:
        seen = []
        df = spark.readStream.schema(SCHEMA).option("header", "true").csv(landing)
        if stateful_keys:
            df = df.withWatermark("event_time", "1 day").dropDuplicates(stateful_keys)

        def sink(batch, batch_id):
            seen.append({"batch_id": batch_id, "rows": batch.count(),
                         "distinct_event_ids": batch.select("event_id").distinct().count()})

        try:
            q = (df.writeStream.foreachBatch(sink).option("checkpointLocation", checkpoint)
                 .trigger(availableNow=True).start())
            q.awaitTermination()
            results[phase] = {"outcome": "ran", "batches": seen}
        except Exception as e:  # noqa: BLE001 - the error IS the result being recorded
            msg = str(e).strip().splitlines()
            text = str(e)
            classes = list(dict.fromkeys(re.findall(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)?)\]", text)))
            results[phase] = {"outcome": "refused", "error": type(e).__name__,
                              "error_classes": classes,
                              "message": " | ".join(m.strip() for m in msg[:6])[:900],
                              "batches": seen}
        print(json.dumps({phase: results[phase]}), flush=True)

    for f in files[:3]:
        shutil.copy(f, landing)
    run("A_v1_stateless", None, ckpt)

    shutil.copy(files[3], landing)
    shutil.copy(files[0], os.path.join(landing, "events_reupload_" + os.path.basename(files[0])))
    run("B_same_checkpoint_add_dropDuplicates", ["event_id", "event_time"], ckpt)

    shutil.copy(files[4],
                os.path.join(landing, "events_c_" + os.path.basename(files[4])))
    run("C_same_checkpoint_change_key", ["event_id", "session_id", "event_time"], ckpt)

    run("D_new_name_new_checkpoint", ["event_id", "event_time"], ckpt_v2)
    shutil.copy(files[5], landing)  # a new file, so E runs a batch and loads its state
    run("E_working_state_change_key", ["event_id", "session_id", "event_time"], ckpt_v2)

    a_rows = sum(b["rows"] for b in results["A_v1_stateless"]["batches"])
    def data_rows(path: str) -> int:
        with open(path, encoding="utf-8") as fh:
            return sum(1 for line in fh if line.strip()) - 1
    reupload_rows = data_rows(files[0])
    landed_rows = sum(data_rows(f) for f in glob.glob(os.path.join(landing, "*.csv")))
    print(json.dumps({"summary": {
        "work_dir": work, "files_used": [os.path.basename(f) for f in files[:FILES_NEEDED]],
        "rows_in_A": a_rows, "rows_in_reuploaded_file": reupload_rows,
        "rows_in_all_landed_files": landed_rows,
        "rows_D_kept": sum(b["rows"] for b in results["D_new_name_new_checkpoint"]["batches"])}}),
          flush=True)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/opt/kloudkart/landing/_archive")
