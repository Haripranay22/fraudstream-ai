"""Smoke test for the Spark setup: read both Kafka topics as a batch, parse them, check them.

Run: `make spark-smoke` (inside the Spark container). Exit 0 = all checks pass.
Not the scoring job: it reads everything once and stops. It reads fraud.labels only to check
them; the label join below is a check, never a pattern for scoring code (#63).
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.eval_schemas import LABEL_REQUIRED, LABEL_SCHEMA
from streaming.schemas import PATTERNS, TOPIC_LABELS, TOPIC_RAW
from streaming.settings import KAFKA_BOOTSTRAP_SERVERS
from streaming.spark_schemas import parse


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    """Everything in the topic right now, as a batch (a stream would use readStream)."""
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())


def count_true(col: str) -> F.Column:
    return F.coalesce(F.sum(F.col(col).cast("int")), F.lit(0))


def main() -> int:
    spark = SparkSession.builder.appName("smoke-read").getOrCreate()

    raw = parse(read_topic(spark, TOPIC_RAW)).cache()
    labels = parse(read_topic(spark, TOPIC_LABELS), LABEL_SCHEMA, "label_time", LABEL_REQUIRED,
                   max_future_s=None).cache()

    r = raw.withColumn("_key_mismatch", F.col("_key") != F.col("card_id")).agg(
        F.count("*").alias("rows"),
        F.countDistinct("txn_id").alias("unique"),
        count_true("_corrupt").alias("corrupt"),
        count_true("_key_mismatch").alias("key_mismatch"),
        F.min("event_time").alias("ev_min"), F.max("event_time").alias("ev_max"),
        F.min("kafka_time").alias("k_min"), F.max("kafka_time").alias("k_max"),
    ).first()
    lab = labels.agg(F.count("*").alias("rows"), count_true("_corrupt").alias("corrupt")).first()
    orphans = labels.join(raw, "txn_id", "left_anti").count()   # labels whose txn never arrived
    patterns = {row["fraud_pattern"]: row["count"] for row in labels.groupBy("fraud_pattern").count().collect()}

    print(f"\nraw: {r['rows']:,} rows | {r['unique']:,} unique txn_ids | "
          f"duplicates {r['rows'] - r['unique']:,} | corrupt {r['corrupt']} | key != card_id {r['key_mismatch']}")
    print(f"event_time (payload):  {r['ev_min']} -> {r['ev_max']}   <- what windows use")
    print(f"kafka_time (sent at):  {r['k_min']} -> {r['k_max']}   <- arrival, latency only")
    print("rows per partition:", {row["partition"]: row["count"]
                                  for row in raw.groupBy("partition").count().orderBy("partition").collect()})
    print(f"labels: {lab['rows']:,} | corrupt {lab['corrupt']} | without a txn: {orphans} | by pattern: {patterns}")
    print("raw schema:", ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in raw.schema.fields))

    checks = {
        "raw topic not empty": r["rows"] > 0,
        "no corrupt raw messages": r["corrupt"] == 0,
        "every key equals card_id": r["key_mismatch"] == 0,
        "labels topic not empty": lab["rows"] > 0,
        "no corrupt labels": lab["corrupt"] == 0,
        "every label joins a txn": orphans == 0,
        "only known patterns": set(patterns) <= set(PATTERNS),
    }
    print()
    for name, ok in checks.items():
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    spark.stop()
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
