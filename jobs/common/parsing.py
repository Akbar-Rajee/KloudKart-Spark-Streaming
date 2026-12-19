"""
parsing.py - the ONE definition of how a raw feed line becomes a clean event.

Used by both the diagnosis profiler (profile_feed.py) and the streaming job, so
"what counts as malformed" can never drift between what we report and what we
load.

Design rules
------------
* Built-in Spark functions only. No Python UDFs: they move every row out of the
  JVM into Python and back, which is slow and the brief forbids them on the hot
  path.
* Read files as TEXT, not with the CSV reader's header option. ~2% of files have
  no header line; header=true would silently swallow their first event. We split
  lines ourselves, drop header lines by content, and keep every original line so
  a quarantined row can be shown exactly as it arrived.
* Never crash on bad data: every check is a "try_" function or a regex guard, so
  Spark's ANSI mode (on by default in Spark 4) cannot throw mid-batch.
* Quarantine only rows we cannot trust as an event. Rows whose event is real but
  a side field is damaged (price, product id, session) are KEPT and FLAGGED:
  dropping them would undercount purchases, which is the error Nana fears most.
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .rules import ALLOWED_CATEGORIES, MAX_QUANTITY, MAX_UNIT_PRICE_GHS, NUL

FEED_COLUMNS = ["event_id", "event_time", "session_id", "customer_id", "product_id",
                "category", "event_type", "quantity", "unit_price", "currency",
                "device", "city"]
# one spare column absorbs the optional `ab_variant` column some files carry
CSV_SCHEMA = ", ".join(f"{c} STRING" for c in FEED_COLUMNS + ["extra_col"])
HEADER_PREFIX = "event_id,"

# lower-cased, trimmed spelling -> canonical value
EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
if set(CATEGORIES.values()) != set(ALLOWED_CATEGORIES):   # checked once, at import
    raise ImportError("parsing.CATEGORIES and rules.ALLOWED_CATEGORIES disagree")

# event_time sanity window: anything outside is treated as an invalid timestamp
MIN_PLAUSIBLE_TS = "2020-01-01 00:00:00"
MAX_FUTURE_SKEW_HOURS = 1


def _lookup(col: Column, mapping: dict) -> Column:
    """Chained CASE WHEN (safe under ANSI; unknown -> NULL)."""
    expr = None
    for k, v in mapping.items():
        expr = F.when(col == F.lit(k), F.lit(v)) if expr is None else expr.when(col == F.lit(k), F.lit(v))
    return expr


def _blank_to_null(col: Column) -> Column:
    t = F.trim(col)
    return F.when(t == "", None).otherwise(t)


def explode_lines(files: DataFrame) -> DataFrame:
    """files: a DataFrame read with spark.read/readStream.text(..., wholetext=True)
    that also carries source_file and landed_at. Returns one row per physical line
    with its 1-based line number, and file_complete: whether the file ends with a
    newline. csv.writer ends every row with one, so a file that does not was most
    likely read while still being copied (data finding F6): the job logs it."""
    return (files
            .select("source_file", "landed_at",
                    F.col("value").endswith("\n").alias("file_complete"),
                    F.posexplode(F.split(F.col("value"), r"\r?\n")).alias("pos", "raw_line"))
            .withColumn("line_no", F.col("pos") + 1)
            .drop("pos")
            # the file's final newline yields one empty trailing element: not a line
            .filter(F.col("raw_line") != ""))


def classify_lines(lines: DataFrame, min_expected_tokens: int | None = None) -> DataFrame:
    """Adds line_kind (header | data), token counts and the file-level facts
    needed to recognise a truncated row. Needs whole files in the same DataFrame
    (true for a batch read and for each streaming micro-batch from a folder).

    min_expected_tokens: a floor for the expected width, for sources that carry
    no header and may split one producer batch across micro-batches (the queue,
    ADR-006). Without it, a split part holding only a truncated row would set the
    width it is judged against, and pass."""
    is_header = F.col("raw_line").startswith(HEADER_PREFIX)
    # count CSV fields: blank out quoted sections first so "Accra, Greater Accra"
    # and "1,240.00" are not split on their inner comma
    unquoted = F.regexp_replace("raw_line", r'"[^"]*"', '""')
    tokens = F.length(unquoted) - F.length(F.regexp_replace(unquoted, ",", "")) + 1
    by_file = Window.partitionBy("source_file")
    return (lines
            .withColumn("line_kind", F.when(is_header, "header").otherwise("data"))
            .withColumn("n_tokens", tokens)
            .withColumn("file_has_header", F.max(is_header.cast("int")).over(by_file) == 1)
            .withColumn("expected_tokens",
                        F.coalesce(F.max(F.when(is_header, F.col("n_tokens"))).over(by_file),
                                   F.max("n_tokens").over(by_file)))
            .withColumn("expected_tokens",
                        F.col("expected_tokens") if min_expected_tokens is None
                        else F.greatest("expected_tokens", F.lit(min_expected_tokens))))


def parse_events(classified: DataFrame) -> DataFrame:
    """Data lines -> typed, normalised columns + quarantine_reason (NULL = valid)
    + flags for kept-but-damaged fields."""
    d = classified.filter(F.col("line_kind") == "data")
    d = d.withColumn("f", F.from_csv("raw_line", CSV_SCHEMA, {"mode": "PERMISSIVE"}))
    raw = {c: F.col(f"f.{c}") for c in FEED_COLUMNS}

    # ---- event_time: four legitimate formats, all UTC (Ghana is UTC+0 all year)
    t = F.trim(raw["event_time"])
    ts_space = F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss"))
    ts_iso = F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"))
    ts_epoch = F.when(t.rlike(r"^[0-9]{12,14}$"), F.timestamp_millis(t.try_cast("bigint")))
    ts_dmy = F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm"))
    ts = F.coalesce(ts_space, ts_iso, ts_epoch, ts_dmy)
    time_format = (F.when(ts_space.isNotNull(), "yyyy-MM-dd HH:mm:ss")
                   .when(ts_iso.isNotNull(), "ISO-8601 +00:00")
                   .when(ts_epoch.isNotNull(), "epoch millis")
                   .when(ts_dmy.isNotNull(), "dd/MM/yyyy HH:mm"))
    plausible = ((ts >= F.to_timestamp(F.lit(MIN_PLAUSIBLE_TS))) &
                 (ts <= F.col("landed_at") + F.expr(f"INTERVAL {MAX_FUTURE_SKEW_HOURS} HOURS")))

    # ---- event_type / category: spelling variants are normal, not errors
    etype = _lookup(F.lower(F.trim(raw["event_type"])), EVENT_TYPES)
    cat_key = F.lower(F.regexp_replace(F.trim(F.regexp_replace(raw["category"], "&", "and")), r"\s+", " "))
    category = _lookup(cat_key, CATEGORIES)

    # ---- quantity
    qty = F.trim(raw["quantity"]).try_cast("int")

    # ---- price: GHS as a plain number, or pesewas (currency GHp, x100).
    # Text forms ("GHS 240.00", "1,240.00") are NOT salvaged: diagnosis showed the
    # same 240.00 / 1240.00 appear across unrelated products whose true price is
    # fixed, i.e. they are placeholders, not that product's price. Unknown > wrong.
    p = F.trim(raw["unit_price"])
    p_num = F.when(p.rlike(r"^[0-9]+(\.[0-9]{1,2})?$"), p.try_cast("decimal(14,2)"))
    cur = F.upper(F.trim(raw["currency"]))
    p_ghs = F.when(cur == "GHP", (p_num / 100).cast("decimal(14,2)")).otherwise(p_num)
    price_status = (F.when(p.isNull() | F.lower(p).isin("n/a", "null"), "missing")
                    .when(p_num.isNull(), "corrupt_text")
                    .when(cur.isNull() | ~cur.isin("GHS", "GHP"), "unknown_currency")
                    # kept, price unknown: a damaged side field (rules.MAX_UNIT_PRICE_GHS)
                    .when(p_ghs > F.lit(MAX_UNIT_PRICE_GHS), "implausible_price")
                    .when(cur == "GHP", "pesewas_converted")
                    .otherwise("ok"))
    price_ghs = F.when(price_status.isin("pesewas_converted", "ok"), p_ghs)

    pid_txt = F.trim(raw["product_id"])
    product_id = F.when(pid_txt.rlike(r"^[0-9]{1,9}$"), pid_txt.cast("int"))

    quarantine_reason = (
        # first: PostgreSQL text cannot hold NUL, so no part of such a line is stored as is
        F.when(F.col("raw_line").contains(NUL), "contains_nul")
        .when(F.col("n_tokens") < F.col("expected_tokens"), "truncated_row")
        .when(~F.coalesce(F.trim(raw["event_id"]).rlike(r"^e-[0-9a-f]{13}$"), F.lit(False)), "invalid_event_id")
        .when(ts.isNull(), "invalid_event_time")
        .when(~plausible, "implausible_event_time")
        .when(etype.isNull(), "unknown_event_type")
        .when(qty.isNull() | (qty < 1), "invalid_quantity")
        .when(qty > MAX_QUANTITY, "implausible_quantity"))

    return d.select(
        "source_file", "landed_at", "line_no", "raw_line", "n_tokens", "expected_tokens",
        "file_has_header",
        F.trim(raw["event_id"]).alias("event_id"),
        ts.alias("event_time"),
        time_format.alias("time_format"),
        raw["event_time"].alias("event_time_raw"),
        _blank_to_null(raw["session_id"]).alias("session_id"),
        _blank_to_null(raw["customer_id"]).alias("customer_id"),
        product_id.alias("product_id"),
        raw["product_id"].alias("product_id_raw"),
        category.alias("category_label"),
        raw["category"].alias("category_raw"),
        etype.alias("event_type"),
        raw["event_type"].alias("event_type_raw"),
        qty.alias("quantity"),
        price_ghs.alias("unit_price_ghs"),
        price_status.alias("price_status"),
        raw["unit_price"].alias("unit_price_raw"),
        raw["currency"].alias("currency_raw"),
        _blank_to_null(raw["device"]).alias("device"),
        # "Kumasi, Greater Accra": a region suffix glued onto the city (often the
        # wrong region). Keep the city; the original stays in raw_line.
        _blank_to_null(F.regexp_replace(raw["city"], r",\s*Greater Accra$", "")).alias("city"),
        quarantine_reason.alias("parse_reason"),
    )


def apply_catalogue(parsed: DataFrame, catalogue: DataFrame = None) -> DataFrame:
    """Decide the category an event is counted under, and the final quarantine
    reason.

    The category label carried by an event is sometimes WRONG, not just
    mis-spelled (diagnosis: products seen under 2-3 categories). The product
    catalogue is the authority; the label is only a fallback for products the
    catalogue does not know.

    catalogue: DataFrame(product_id INT, catalogue_category STRING, list_price_ghs DECIMAL)
    """
    if catalogue is None:
        df = (parsed.withColumn("catalogue_category", F.lit(None).cast("string"))
                    .withColumn("list_price_ghs", F.lit(None).cast("decimal(14,2)")))
    else:
        df = parsed.join(F.broadcast(catalogue), "product_id", "left")
    category = F.coalesce(F.col("catalogue_category"), F.col("category_label"))
    return (df
            .withColumn("category", category)
            .withColumn("category_source",
                        F.when(F.col("catalogue_category").isNotNull(), "catalogue")
                         .when(F.col("category_label").isNotNull(), "label"))
            .withColumn("category_label_mismatch",
                        F.col("catalogue_category").isNotNull() & F.col("category_label").isNotNull() &
                        (F.col("catalogue_category") != F.col("category_label")))
            .withColumn("quarantine_reason",
                        F.coalesce(F.col("parse_reason"),
                                   F.when(category.isNull(), F.lit("unknown_category")))))


def derive_catalogue(parsed: DataFrame) -> DataFrame:
    """Product reference derived from the feed itself, using only rows whose
    category is spelled EXACTLY canonically and whose price is clean. In
    production this comes from the product master; we have none, so we derive
    it and prove it is unambiguous (one category, one price per product)."""
    clean = parsed.filter(F.col("parse_reason").isNull() &
                          F.col("product_id").isNotNull() &
                          F.col("category_raw").isin(*CATEGORIES.values()))
    return (clean.groupBy("product_id")
            .agg(F.count("*").alias("n_rows"),
                 F.countDistinct("category_label").alias("n_categories"),
                 F.max("category_label").alias("catalogue_category"),
                 F.countDistinct(F.when(F.col("price_status") == "ok", F.col("unit_price_ghs"))).alias("n_prices"),
                 F.max(F.when(F.col("price_status") == "ok", F.col("unit_price_ghs"))).alias("list_price_ghs")))


def read_feed_batch(spark, path_glob: str) -> DataFrame:
    """Batch read of whole files, for diagnosis and reconciliation."""
    return (spark.read.text(path_glob, wholetext=True)
            .select("value",
                    F.col("_metadata.file_name").alias("source_file"),
                    F.col("_metadata.file_modification_time").alias("landed_at")))
