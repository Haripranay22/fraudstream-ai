"""Spark schema for transactions.raw, and parsing (Stage 2, #61, #62).

- Explicit StructType: Spark never infers types from the data.
- Event time comes from the payload (`event_time` = swipe time), never the Kafka timestamp
  (= when the producer sent it). They differ: late events, replays, simulated clock.
- Bad messages are kept, never dropped and never crash the job: `_corrupt` is true when the
  JSON is unreadable or a required field is missing/unparseable (#62), and `_raw` keeps the text.
  No dead-letter topic for now; the scoring job sets corrupt rows aside before dedupe.

Raw only. The label schema lives in streaming/eval_schemas.py so scoring code can't reach it.
Field names and types are pinned in tests/spark/test_spark_schemas.py.
"""

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

RAW_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("card_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("mcc", StringType()),           # a code, not a number: "0742" must keep its 0
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("channel", StringType()),
    StructField("lat", DoubleType()),           # merchant location; null online
    StructField("lon", DoubleType()),
    StructField("status", StringType()),
    StructField("event_time", StringType()),    # ISO-8601 UTC; parse() turns it into a timestamp
])

# A txn can't be scored without these (#62): no id to dedupe/join, no card to group by,
# no time for event-time windows, no amount for the amount rules.
RAW_REQUIRED = ("txn_id", "card_id", "event_time", "amount")


def parse(kafka_df: DataFrame, schema: StructType = RAW_SCHEMA, time_col: str = "event_time",
          required: Sequence[str] = RAW_REQUIRED) -> DataFrame:
    """Kafka rows (key, value, partition, offset, timestamp...) -> one column per message field.

    `time_col` is parsed from an ISO string into a UTC timestamp; an unparseable value becomes
    null (try_to_timestamp: Spark 4's ANSI mode makes to_timestamp throw, which would crash-loop
    a stream on one bad message). Adds metadata columns, never model inputs:
    `_key` (Kafka key), `partition`, `offset`, `kafka_time` (send time, latency only),
    `_corrupt`, `_raw` (message text, only when corrupt).
    """
    text = F.col("value").cast("string")
    parsed = kafka_df.select(
        F.from_json(text, schema).alias("m"),
        text.alias("_text"),
        F.col("key").cast("string").alias("_key"),
        "partition", "offset",
        F.col("timestamp").alias("kafka_time"),
    ).select("m.*", "_text", "_key", "partition", "offset", "kafka_time")
    parsed = parsed.withColumn(time_col, F.try_to_timestamp(F.col(time_col)))

    strings = {f.name for f in schema.fields if isinstance(f.dataType, StringType)}
    missing = [F.col(c).isNull() | (F.trim(F.col(c)) == "") if c in strings else F.col(c).isNull()
               for c in required]
    corrupt = missing[0]
    for m in missing[1:]:
        corrupt = corrupt | m
    return (parsed
            .withColumn("_corrupt", corrupt)
            .withColumn("_raw", F.when(F.col("_corrupt"), F.col("_text")))
            .drop("_text"))
