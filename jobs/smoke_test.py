"""
smoke_test.py - proves the runtime is wired correctly before we trust it.

Checks, in order:
  1. Spark starts in local mode with the pinned resources.
  2. Spark can READ from PostgreSQL over JDBC (driver baked into the image).
  3. psycopg can open a transaction from the driver (used later in foreachBatch).
  4. The landing/ and checkpoints/ mounts are visible and writable.

Credentials come ONLY from environment variables injected by docker compose
from the git-ignored .env file. Nothing secret is printed.

Run:  docker compose exec spark spark-submit /opt/kloudkart/jobs/smoke_test.py
"""
import os
import sys
import time

import psycopg
from pyspark.sql import SparkSession

PG = {k: os.environ[k] for k in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")}
JDBC_URL = f"jdbc:postgresql://{PG['PGHOST']}:{PG['PGPORT']}/{PG['PGDATABASE']}"

ok = True
spark = SparkSession.builder.appName("kloudkart-smoke-test").getOrCreate()
sc = spark.sparkContext
print(f"[1] Spark {spark.version} master={sc.master} defaultParallelism={sc.defaultParallelism}")

df = (spark.read.format("jdbc")
      .option("url", JDBC_URL)
      .option("user", PG["PGUSER"])
      .option("password", PG["PGPASSWORD"])
      .option("query", "select version() as v, now() as db_now")
      .load())
row = df.first()
print(f"[2] JDBC read OK: {row['v'].split(',')[0]} | db_now={row['db_now']}")

with psycopg.connect(host=PG["PGHOST"], port=PG["PGPORT"], dbname=PG["PGDATABASE"],
                     user=PG["PGUSER"], password=PG["PGPASSWORD"]) as conn:
    with conn.transaction():
        (n,) = conn.execute("select 1").fetchone()
    print(f"[3] psycopg transaction OK (select 1 -> {n})")

for d in (os.environ["LANDING_DIR"], os.environ["CHECKPOINT_DIR"]):
    probe = os.path.join(d, f".smoke_{int(time.time())}")
    try:
        with open(probe, "w") as fh:
            fh.write("ok")
        os.remove(probe)
        print(f"[4] {d} visible and writable")
    except OSError as e:
        ok = False
        print(f"[4] FAIL {d}: {e}")

spark.stop()
print("SMOKE TEST PASSED" if ok else "SMOKE TEST FAILED")
sys.exit(0 if ok else 1)
