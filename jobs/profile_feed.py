"""
profile_feed.py - batch diagnosis of a landed feed (Stage 1).

Usage (inside the Spark container):
  spark-submit /opt/kloudkart/jobs/profile_feed.py <folder> <label>
e.g.
  spark-submit /opt/kloudkart/jobs/profile_feed.py /opt/kloudkart/landing/_diag/normal normal

Writes <folder>/../profile_<label>.json with every count used in docs/reports/data_findings.md.
Every physical line in every file ends up in exactly one bucket, and the script
asserts that the buckets add back up to the line total (the reconciliation).
"""
import json
import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common.parsing import (CATEGORIES, apply_catalogue, classify_lines, derive_catalogue,  # noqa: E402
                            explode_lines, parse_events, read_feed_batch)

folder, label = sys.argv[1], sys.argv[2]
spark = (SparkSession.builder.appName(f"kloudkart-profile-{label}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def rows(df, *order):
    return [r.asDict() for r in (df.orderBy(*order) if order else df).collect()]


def kv(df, key, val="n"):
    return {str(r[key]): r[val] for r in df.collect()}


files = read_feed_batch(spark, f"{folder}/events_*.csv")
classified = classify_lines(explode_lines(files)).cache()
parsed0 = parse_events(classified).cache()
cat_all = derive_catalogue(parsed0).cache()
# a real product appears many times; a corrupted id appears once
catalogue = cat_all.filter("n_rows >= 20 and n_categories = 1").select("product_id", "catalogue_category", "list_price_ghs")
parsed = apply_catalogue(parsed0, catalogue).cache()
valid = parsed.filter(F.col("quarantine_reason").isNull()).cache()
quar = parsed.filter(F.col("quarantine_reason").isNotNull())

out = {"label": label, "folder": folder}

# ------------------------------------------------------------------ files
fstats = (classified.groupBy("source_file")
          .agg(F.max(F.col("file_has_header").cast("int")).alias("has_header"),
               F.max("expected_tokens").alias("expected_tokens"),
               F.count("*").alias("lines"),
               F.sum((F.col("line_kind") == "data").cast("int")).alias("data_lines"),
               F.min("landed_at").alias("landed_at")))
EXTRA_COLUMN_TOKENS = 13   # a data row with 13 fields = the export's extra column (docs/reports/data_findings.md)
f = fstats.agg(F.count("*").alias("files"),
               F.sum(1 - F.col("has_header")).alias("headerless"),
               F.sum((F.col("expected_tokens") == EXTRA_COLUMN_TOKENS).cast("int")).alias("extra_column"),
               F.sum("lines").alias("physical_lines"),
               F.sum("data_lines").alias("data_lines"),
               F.min("landed_at").alias("first_landed"),
               F.max("landed_at").alias("last_landed"),
               F.min("data_lines").alias("min_rows"),
               F.max("data_lines").alias("max_rows")).first().asDict()
f["header_lines"] = f["physical_lines"] - f["data_lines"]
f["headerless_and_extra"] = fstats.filter((F.col("has_header") == 0) & (F.col("expected_tokens") == EXTRA_COLUMN_TOKENS)).count()
span = (f["last_landed"] - f["first_landed"]).total_seconds()
f["span_seconds"] = span
f["first_landed"], f["last_landed"] = str(f["first_landed"]), str(f["last_landed"])
out["files"] = f
out["rows_per_file"] = {r["source_file"]: r["data_lines"] for r in fstats.collect()}

# ------------------------------------------------------------- reconcile
n_data = parsed.count()
n_quar = quar.count()
n_valid = valid.count()
n_distinct = valid.select("event_id").distinct().count()
out["reconciliation"] = {
    "physical_lines": f["physical_lines"],
    "header_lines": f["header_lines"],
    "data_lines": n_data,
    "quarantined": n_quar,
    "valid_rows": n_valid,
    "distinct_valid_event_ids": n_distinct,
    "duplicate_valid_rows": n_valid - n_distinct,
}
assert f["physical_lines"] == f["header_lines"] + n_data
assert n_data == n_quar + n_valid
out["quarantine_by_reason"] = kv(quar.groupBy("quarantine_reason").agg(F.count("*").alias("n")), "quarantine_reason")
w = Window.partitionBy("quarantine_reason").orderBy("source_file", "line_no")
out["quarantine_samples"] = {
    r["quarantine_reason"]: r["s"] for r in
    quar.withColumn("rn", F.row_number().over(w)).filter("rn <= 4")
        .groupBy("quarantine_reason").agg(F.collect_list("raw_line").alias("s")).collect()}
# truncated rows that would otherwise look valid (shows why token counting matters)
out["truncated_lengths"] = kv(quar.filter("quarantine_reason='truncated_row'")
                              .groupBy("n_tokens", "expected_tokens")
                              .agg(F.count("*").alias("n"))
                              .select(F.concat_ws("/", "n_tokens", "expected_tokens").alias("k"), "n"), "k")
# would the ad-hoc "header=true" approach have lost rows? first line of each headerless file
out["rows_lost_if_header_true"] = f["headerless"]

# ------------------------------------------------- normalisation (valid rows)
out["time_formats"] = kv(valid.groupBy("time_format").agg(F.count("*").alias("n")), "time_format")
out["event_type_spellings"] = rows(valid.groupBy("event_type_raw", "event_type").agg(F.count("*").alias("n")), "event_type", F.desc("n"))
out["category_spellings"] = rows(valid.groupBy("category_raw", "category").agg(F.count("*").alias("n")), "category", F.desc("n"))
out["price_status"] = kv(valid.groupBy("price_status").agg(F.count("*").alias("n")), "price_status")
out["price_status_by_type"] = rows(valid.filter("price_status <> 'ok'").groupBy("price_status", "event_type").agg(F.count("*").alias("n")), "price_status", "event_type")
out["price_raw_samples"] = rows(valid.filter("price_status in ('missing','corrupt_text','unknown_currency')")
                                .groupBy("price_status", "unit_price_raw").agg(F.count("*").alias("n")), "price_status", F.desc("n"))
out["currency"] = kv(parsed.groupBy("currency_raw").agg(F.count("*").alias("n")), "currency_raw")
out["quantity"] = kv(valid.groupBy("quantity").agg(F.count("*").alias("n")), "quantity")
out["quantity_by_type"] = rows(valid.groupBy("event_type", "quantity").agg(F.count("*").alias("n")), "event_type", "quantity")

# product catalogue as observed: a real product appears many times with ONE category and ONE price
prod = (valid.groupBy("product_id")
        .agg(F.count("*").alias("n"),
             F.countDistinct("category").alias("n_categories"),
             F.countDistinct("unit_price_ghs").alias("n_prices"),
             F.min("unit_price_ghs").alias("min_price"), F.max("unit_price_ghs").alias("max_price")))
out["products"] = {
    "missing_product_id": valid.filter(F.col("product_id").isNull()).count(),
    # proof the derived catalogue is unambiguous: from cleanly-spelled rows only
    "derived_catalogue": rows(cat_all.filter("n_rows >= 20"), "product_id"),
    "derived_catalogue_rare_ids": cat_all.filter("n_rows < 20").count(),
    "after_fix_prices_per_product": rows(prod.filter("product_id between 9000 and 9999")
                                         .select("product_id", "n", "n_categories", "n_prices"), "product_id"),
    "out_of_catalogue_rows": valid.filter("product_id is not null and catalogue_category is null").count(),
    "out_of_catalogue_distinct_ids": valid.filter("product_id is not null and catalogue_category is null")
                                          .select("product_id").distinct().count(),
}
canon = F.col("category_raw").isin(*CATEGORIES.values())
out["category_labels"] = {
    "rows_canonical_spelling": valid.filter(canon).count(),
    "rows_canonical_spelling_but_wrong": valid.filter(canon & F.col("category_label_mismatch")).count(),
    "rows_variant_spelling": valid.filter(~canon).count(),
    "rows_variant_spelling_wrong_category": valid.filter(~canon & F.col("category_label_mismatch")).count(),
    "category_source": kv(valid.groupBy("category_source").agg(F.count("*").alias("n")), "category_source"),
}
out["missing_session_id"] = valid.filter(F.col("session_id").isNull()).count()
out["missing_customer_id"] = valid.filter(F.col("customer_id").isNull()).count()
out["cities"] = kv(valid.groupBy("city").agg(F.count("*").alias("n")), "city")
out["devices"] = kv(valid.groupBy("device").agg(F.count("*").alias("n")), "device")

# checkout: synonym of purchase, or a separate "checkout started" step?
sess = (valid.filter("session_id is not null")
        .groupBy("session_id")
        .agg(F.sum((F.lower(F.trim("event_type_raw")) == "checkout").cast("int")).alias("checkout"),
             F.sum(((F.col("event_type") == "purchase") & (F.lower(F.trim("event_type_raw")) != "checkout")).cast("int")).alias("purchase_other"),
             F.sum((F.col("event_type") == "add_to_cart").cast("int")).alias("carts")))
out["checkout_analysis"] = {
    "sessions_with_checkout": sess.filter("checkout > 0").count(),
    "sessions_with_checkout_and_other_purchase_spelling": sess.filter("checkout > 0 and purchase_other > 0").count(),
    "sessions_with_checkout_and_cart": sess.filter("checkout > 0 and carts > 0").count(),
    "checkout_share_of_purchase_rows": valid.filter("event_type='purchase' and lower(trim(event_type_raw))='checkout'").count(),
    "all_purchase_rows": valid.filter("event_type='purchase'").count(),
}

# ------------------------------------------------------------- duplicates
content = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in
                                   ["event_time", "session_id", "customer_id", "product_id", "category",
                                    "event_type", "quantity", "unit_price_ghs", "device", "city"]]), 256)
v2 = valid.withColumn("content", content)
by_id = (v2.groupBy("event_id")
         .agg(F.count("*").alias("occ"),
              F.countDistinct("source_file").alias("files"),
              F.countDistinct("content").alias("contents")))
dup = by_id.filter("occ > 1")
out["duplicates"] = {
    "event_ids_seen_more_than_once": dup.count(),
    "extra_rows": dup.agg(F.sum(F.col("occ") - 1)).first()[0] or 0,
    "identical_same_file": dup.filter("files = 1 and contents = 1").count(),
    "identical_across_files": dup.filter("files > 1 and contents = 1").count(),
    "conflicting_payload": dup.filter("contents > 1").count(),
    "conflicting_payload_extra_rows": dup.filter("contents > 1").agg(F.sum(F.col("occ") - 1)).first()[0] or 0,
}
# For each conflicting id, take every occurrence that is NOT the first-seen one
# and ask: is its content an exact copy of ANOTHER event (different id) in the
# same file? If yes, dropping it on event_id loses no real event.
first = Window.partitionBy("event_id").orderBy("landed_at", "source_file", "line_no")
ranked = v2.withColumn("rk", F.row_number().over(first))
conflict_ids = dup.filter("contents > 1").select("event_id")
later = ranked.join(conflict_ids, "event_id").filter("rk > 1")
twins = (later.alias("l").join(v2.alias("o"),
                               (F.col("l.source_file") == F.col("o.source_file")) &
                               (F.col("l.content") == F.col("o.content")) &
                               (F.col("l.event_id") != F.col("o.event_id")), "left")
         .groupBy("l.event_id", "l.source_file", "l.line_no")
         .agg(F.count("o.event_id").alias("twins")))
out["duplicates"]["conflict_later_rows"] = twins.count()
out["duplicates"]["conflict_later_rows_copying_another_event_in_same_file"] = twins.filter("twins > 0").count()
first_occ = ranked.filter("rk = 1")
gap = (later.join(first_occ.select("event_id", F.col("landed_at").alias("first_landed")), "event_id")
       .select(((F.col("landed_at").cast("double") - F.col("first_landed").cast("double")) / 60).alias("m")))
out["duplicates"]["conflict_resend_gap_minutes"] = gap.agg(F.min("m"), F.expr("percentile(m,0.5)"), F.max("m")).first().asDict()

# ------------------------------------------------------------- lateness
lat = first_occ.withColumn("late_s", F.col("landed_at").cast("double") - F.col("event_time").cast("double"))
# upper bound of each lateness bucket in seconds; 30 s is the freshness promise,
# 30 min the settle threshold (ADR-003)
LATENESS_BUCKETS_S = [(30, "b) 0-30 s"), (120, "c) 30 s-2 min"), (1800, "d) 2-30 min"),
                      (7200, "e) 30 min-2 h"), (86400, "f) 2-24 h")]
bucket = F.when(F.col("late_s") < 0, "a) event after landing (clock skew)")
for upper_s, label in LATENESS_BUCKETS_S:
    bucket = bucket.when(F.col("late_s") <= upper_s, label)
bucket = bucket.otherwise("g) > 24 h")
out["lateness"] = kv(lat.groupBy(bucket.alias("b")).agg(F.count("*").alias("n")), "b")
out["lateness_by_format"] = rows(lat.groupBy("time_format", bucket.alias("b")).agg(F.count("*").alias("n")), "time_format", "b")
out["lateness_pct"] = lat.agg(*[F.expr(f"percentile(late_s, {p})").alias(f"p{int(p*1000)/10}")
                                for p in (0.5, 0.9, 0.95, 0.97, 0.99, 0.995, 0.999)],
                              F.max("late_s").alias("max")).first().asDict()
out["late_purchases_over_30min"] = lat.filter("event_type='purchase' and late_s > 1800").count()
out["events_crossing_utc_midnight"] = lat.filter(F.to_date("event_time") != F.to_date("landed_at")).count()

# ------------------------------------------------------- business baseline
sb = first_occ.groupBy("category", "event_type").agg(F.count("*").alias("n"))
out["distinct_events_by_category_type"] = rows(sb, "category", "event_type")
sb_label = first_occ.groupBy(F.col("category_label").alias("category"), "event_type").agg(F.count("*").alias("n_label"))
out["scoreboard_label_vs_catalogue"] = rows(sb.join(sb_label, ["category", "event_type"], "full")
                                            .withColumn("diff", F.coalesce("n_label", F.lit(0)) - F.coalesce("n", F.lit(0)))
                                            .filter("diff <> 0"), "category", "event_type")
out["purchase_value_ghs_distinct_events"] = str(first_occ.filter("event_type='purchase'")
                                               .agg(F.sum(F.col("quantity") * F.col("unit_price_ghs"))).first()[0])

out["catalogue_for_seed"] = rows(catalogue, "product_id")
dest = os.path.join(os.path.dirname(folder.rstrip("/")), f"profile_{label}.json")
with open(dest + ".tmp", "w", encoding="utf-8") as fh:   # temp file + rename: never a half-written profile
    json.dump(out, fh, indent=2, default=str)
os.replace(dest + ".tmp", dest)
print(f"PROFILE WRITTEN {dest}")
print(json.dumps(out["reconciliation"], indent=2))
spark.stop()
