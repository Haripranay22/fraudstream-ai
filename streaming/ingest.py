"""2.03 ingest: transactions.raw -> parsed, validated, deduplicated transactions (#47, #58, #65-#69).

Run: make spark JOB=streaming/ingest.py                 (everything in the topic, then stop)
     make spark JOB=streaming/ingest.py ARGS=--follow   (keep running; Ctrl+C to stop)
     make spark JOB=streaming/ingest.py ARGS=--reset    (delete output + checkpoints first: start over)

Two streaming queries, each with its own checkpoint:
  clean -> data/ingest/      valid rows, watermark 10 min on event_time, deduped on txn_id
  bad   -> data/quarantine/  rows that failed validation: raw JSON + reason + Kafka partition/offset

Other jobs (2.06 scoring) reuse read_transactions(); only __main__ writes files.
"""

from __future__ import annotations

import argparse
import os
import shutil
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener

from streaming.schemas import RAW_FIELDS, TOPIC_RAW

WATERMARK = "10 minutes"                    # #65: Spark forgets/drops anything older than max(event_time) - 10 min
MAX_FUTURE_SKEW = "1 hour"                  # #71: event_time this far after the producer's send time = bad clock
MAX_OFFSETS_PER_BATCH = 20000               # default micro-batch size (Kafka messages)
FOLLOW_TRIGGER = "5 seconds"                # --follow: one micro-batch every 5 s
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSX"     # producer format: 2026-09-01T13:05:07.123Z (#33)
CHANNELS = ("online", "in_store")
STATUSES = ("approved", "declined")
NULLABLE = ("lat", "lon")                   # null for online txns (#41); in-store must have both (#73)
ID_FIELDS = ("txn_id", "card_id", "customer_id", "merchant_id", "mcc", "currency")   # must not be empty strings
JSON_NUMBER = r"^-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$"

# Explicit schema, no inference (#58). amount is Decimal: money in double drifts by cents when summed (#69).
TXN_SCHEMA = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("card_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("mcc", T.StringType()),
    T.StructField("amount", T.DecimalType(12, 2)),
    T.StructField("currency", T.StringType()),
    T.StructField("channel", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("status", T.StringType()),
    T.StructField("event_time", T.StringType()),   # parsed to a timestamp below
])
if tuple(f.name for f in TXN_SCHEMA) != RAW_FIELDS:
    raise RuntimeError("TXN_SCHEMA must match RAW_FIELDS in streaming/schemas.py")

# Kept for tracing + latency (2.11). kafka_ts = the Kafka record timestamp = producer send time (CreateTime,
# wall clock), never event time: never window on it.
KAFKA_COLS = ("partition", "offset", "kafka_ts")


def _any(conds: list[Column]) -> Column:
    return reduce(lambda a, b: a | b, conds)


def _error(c: dict[str, Column], keys: Column, kafka_key: Column, kafka_ts: Column) -> Column:
    """Why a message is invalid, or null if it is valid. The first failing check wins.
    Invalid JSON (incl. NaN/Infinity, which JSON doesn't allow) is `not_json`."""
    expected = F.array_sort(F.array(*[F.lit(f) for f in RAW_FIELDS]))
    any_required_null = _any([c[f].isNull() for f in RAW_FIELDS if f not in NULLABLE and f != "event_time"])
    amount_is_number = c["amount_text"].rlike(JSON_NUMBER)
    bad_location = (((c["channel"] == "in_store") & (c["lat"].isNull() | c["lon"].isNull()))
                    | ~c["lat"].between(-90, 90) | ~c["lon"].between(-180, 180))   # null lat/lon: between -> null, not true
    return (F.when(keys.isNull(), "not_json")
             .when(F.array_sort(keys) != expected, "schema_mismatch")      # extra or missing field, e.g. a leaked label
             .when(amount_is_number & c["amount"].isNull(), "bad_value")    # a number too big for Decimal(12,2) (#73)
             .when(c["event_time_str"].isNull() | any_required_null, "null_or_bad_type")
             .when(c["event_time"].isNull(), "bad_event_time")
             # one far-future event_time would push the watermark ahead and drop every later row as too late (#71)
             .when(c["event_time"] > kafka_ts + F.expr(f"INTERVAL {MAX_FUTURE_SKEW}"), "future_event_time")
             .when(~c["channel"].isin(*CHANNELS) | ~c["status"].isin(*STATUSES), "bad_value")
             .when(c["amount"] <= 0, "bad_value")
             .when(c["amount_text"].rlike(r"\.[0-9]{3,}"), "bad_value")     # fractional cents: Decimal would round silently (#73)
             .when(_any([F.trim(c[f]) == "" for f in ID_FIELDS]), "bad_value")
             .when(bad_location, "bad_value")                               # impossible travel needs in-store locations (#73)
             .when(~kafka_key.eqNullSafe(c["card_id"]), "key_mismatch"))  # partitioning relies on key = card_id (#18)


def parse(raw: DataFrame) -> DataFrame:
    """Kafka rows -> one row per message: the txn fields, event_time as a UTC timestamp, and `error` (null = valid)."""
    value = F.col("value").cast("string")
    kafka_key = F.col("key").cast("string")
    t = F.from_json(value, TXN_SCHEMA)          # PERMISSIVE: a bad field becomes null instead of failing the job
    c = {f: t[f] for f in RAW_FIELDS}
    c["event_time_str"] = t["event_time"]
    c["amount_text"] = F.get_json_object(value, "$.amount")   # the amount as sent, before Decimal rounding
    c["event_time"] = F.try_to_timestamp(t["event_time"], F.lit(TS_FORMAT))   # try_: null instead of an ANSI error
    return raw.select(
        *[c[f].alias(f) for f in RAW_FIELDS],
        F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"),
        kafka_key.alias("kafka_key"), value.alias("raw_json"),
        _error(c, F.json_object_keys(value), kafka_key, F.col("timestamp")).alias("error"),
    )


def valid(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("error").isNull()).select(*RAW_FIELDS, *KAFKA_COLS)


def invalid(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("error").isNotNull()).select("error", "raw_json", "kafka_key", *KAFKA_COLS)


def dedupe(txns: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """One row per txn_id (#47, #67). Spark keeps each txn_id in state until the watermark passes its event_time.
    Rows older than the watermark are dropped here, as Spark does in every stateful step (#66)."""
    return txns.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["txn_id"])


def read_kafka(spark: SparkSession, starting_offsets: str = "earliest", max_offsets: int | None = None) -> DataFrame:
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
              .option("subscribe", TOPIC_RAW)
              .option("startingOffsets", starting_offsets))   # only used on a query's FIRST run; then the checkpoint wins
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


def read_transactions(spark: SparkSession, **kafka_opts) -> tuple[DataFrame, DataFrame]:
    """(clean deduped txns, invalid messages) as streaming DataFrames.
    The clean stream already has the watermark + dedupe, so it inherits the too-late drops (#66).
    A job that needs its own watermark should build from parse() + valid() instead."""
    parsed = parse(read_kafka(spark, **kafka_opts))
    return dedupe(valid(parsed)), invalid(parsed)


def dropped_too_late(progress) -> int:
    return sum(op.numRowsDroppedByWatermark for op in progress.stateOperators)


class BatchReport(StreamingQueryListener):
    """Prints one line per micro-batch while the job runs, incl. rows dropped as too late (Spark only reports a count, #66).
    Listener events arrive asynchronously: use query.recentProgress for final totals."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        dropped = dropped_too_late(p)
        wm = p.eventTime.get("watermark", "-")
        print(f"[{p.name}] batch {p.batchId}: read {p.numInputRows:,} | watermark {wm} | too late {dropped:,}")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--follow", action="store_true", help="keep running instead of stopping at the end of the topic")
    ap.add_argument("--reset", action="store_true", help="delete output + checkpoints first")
    ap.add_argument("--max-offsets", type=int, default=MAX_OFFSETS_PER_BATCH, help="max Kafka messages per micro-batch")
    ap.add_argument("--out", default="data/ingest")
    ap.add_argument("--quarantine", default="data/quarantine")
    ap.add_argument("--checkpoint", default="checkpoints/ingest")
    args = ap.parse_args()

    if args.reset:
        for path in (args.out, args.quarantine, args.checkpoint):
            if os.path.exists(path):
                shutil.rmtree(path)   # fail loudly: a stale checkpoint next to deleted output resumes mid-topic

    spark = (SparkSession.builder.appName("ingest")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.numRecentProgressUpdates", 100000)   # keep every batch's progress for the totals
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    report = BatchReport()
    spark.streams.addListener(report)

    clean, bad = read_transactions(spark, max_offsets=args.max_offsets)
    trigger = {"processingTime": FOLLOW_TRIGGER} if args.follow else {"availableNow": True}
    queries = [
        df.writeStream.queryName(name).format("parquet")
          .option("path", path).option("checkpointLocation", f"{args.checkpoint}/{name}")
          .outputMode("append").trigger(**trigger).start()
        for name, df, path in (("clean", clean, args.out), ("bad", bad, args.quarantine))
    ]
    for q in queries:
        q.awaitTermination()

    # Proof for 2.03: no txn_id twice in the output (batch read of what the stream wrote)
    dropped = sum(dropped_too_late(p) for p in queries[0].recentProgress)
    if os.path.exists(args.out):
        out = spark.read.parquet(args.out)
        rows, unique = out.count(), out.select("txn_id").distinct().count()
        print(f"\nclean: {rows:,} rows, {unique:,} unique txn_id -> {'OK' if rows == unique else 'DUPLICATES'}")
    print(f"too late (dropped by the watermark, this run): {dropped:,}")
    if os.path.exists(args.quarantine):
        spark.read.parquet(args.quarantine).groupBy("error").count().show()
    spark.streams.removeListener(report)   # else a last async progress event hits a closed Python side
    spark.stop()


if __name__ == "__main__":
    main()
