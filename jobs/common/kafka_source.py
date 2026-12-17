"""
kafka_source.py - the queue as a source (Stage 10 stretch, ADR-006).

Turns the topic into the SAME shape of rows the folder source produces
(source_file, landed_at, line_no, raw_line), so everything after the source
(parsing, quarantine, the writer and its three duplicate guards) is unchanged.

Message layout (event_generator.py header): one message per CSV row, no header
line; key = session_id; value = the row; header batch_file = the file name the
batch would have had in folder mode.

Mapping:
  source_file  <- header batch_file (the producer's batch, the unit a file was);
                  if absent: kafka:<topic>/<partition>
  landed_at    <- the message timestamp (CreateTime: when the producer sent it)
  line_no      <- the message offset within its partition (its exact position)
  raw_line     <- the value as UTF-8 text

Position in the stream: Spark records the offsets it has read in the query's
CHECKPOINT (offsets/N), not in a broker consumer group. Spark does not commit
offsets to the broker, so on restart it resumes from the checkpoint; with the
checkpoint gone it starts from `startingOffsets` (earliest here: re-read what
the broker still retains; duplicates are then rejected by event_id).
failOnDataLoss=true: if offsets the checkpoint expects were deleted by retention,
the query stops loudly instead of silently skipping them.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# one micro-batch takes at most this many messages; at ~80 rows per producer batch
# this is about the same cap as maxFilesPerTrigger in folder mode
ROWS_PER_FILE_ESTIMATE = 120


def kafka_lines(spark: SparkSession, bootstrap: str, topic: str, max_files_per_trigger: int,
                starting_offsets: str = "earliest") -> DataFrame:
    msgs = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)   # only used when the checkpoint is new
            .option("failOnDataLoss", "true")
            .option("includeHeaders", "true")
            .option("maxOffsetsPerTrigger", int(max_files_per_trigger) * ROWS_PER_FILE_ESTIMATE)
            .load())
    batch_file = F.expr("filter(headers, h -> h.key = 'batch_file')[0].value").cast("string")
    return msgs.select(
        F.coalesce(batch_file, F.format_string("kafka:%s/%d", F.col("topic"), F.col("partition")))
         .alias("source_file"),
        F.col("timestamp").alias("landed_at"),
        F.col("offset").cast("int").alias("line_no"),
        F.col("value").cast("string").alias("raw_line"))
