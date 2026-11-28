"""2.06 scoring job: transactions.raw -> rules -> transactions.scored + alerts (#83-#87).

Run (after ingest.py and profiles.py, see README):
  make spark JOB=streaming/score_stream.py                 (everything in the topic, then stop)
  make spark JOB=streaming/score_stream.py ARGS=--follow   (keep running; Ctrl+C to stop)
  make spark JOB=streaming/score_stream.py ARGS=--reset    (delete checkpoints first: rescore from the start)

Two streaming queries, each with its own checkpoint:
  scored    one stateful scoring pass per micro-batch (foreachBatch, #86): the batch is cached, then written
            to transactions.scored (every txn) and to alerts (every txn whose action isn't allow)
  merchant  per-merchant card testing (#78) -> alerts
Delivery is at-least-once (#87): a crash mid-batch re-sends that batch on restart. Downstream dedupes on
txn_id (scored) and alert_id (alerts).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.ingest import BatchReport, dropped_too_late, read_transactions
from streaming.rules import merchant_alerts, score
from streaming.rules_core import ALLOW
from streaming.schemas import ALERT_FIELDS, SCORED_FIELDS, TOPIC_ALERTS, TOPIC_RAW, TOPIC_SCORED

JSON_OPTS = {"ignoreNullFields": "false",                         # stable schema: a field that doesn't apply is null
             "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSX"}     # same ISO-8601 UTC "...Z" as the producer (#33)
FOLLOW_TRIGGER = "5 seconds"
TOPIC_CHECK_TIMEOUT_S = 15
# Explicit, not left to client defaults (#87): idempotence stops broker-retry duplicates within one producer
# session; task/batch retries can still re-send (at-least-once).
SINK_OPTS = {"kafka.acks": "all", "kafka.enable.idempotence": "true",
             "kafka.max.in.flight.requests.per.connection": "5"}


def _kafka_records(df: DataFrame, key: Column, fields: tuple[str, ...]) -> DataFrame:
    return df.select(key.cast("string").alias("key"),
                     F.to_json(F.struct(*[F.col(f) for f in fields]), JSON_OPTS).alias("value"))


def scored_records(scored: DataFrame) -> DataFrame:
    """Scored txns -> (key, value) for transactions.scored. Key = card_id, like raw (#83)."""
    return _kafka_records(scored, F.col("card_id"), SCORED_FIELDS)


def txn_alerts(scored: DataFrame) -> DataFrame:
    """Every scored txn whose action isn't allow -> an alert row (#84, #85)."""
    return (scored.where(F.col("action") != ALLOW).select(
        F.concat(F.lit("txn:"), "txn_id").alias("alert_id"), F.lit("txn").alias("alert_type"),
        F.col("card_id").alias("entity_id"), "action", "reasons", "event_time",
        "txn_id", "card_id", "customer_id", "merchant_id", "amount",
        F.lit(None).cast("array<string>").alias("card_ids"), F.lit(None).cast("int").alias("distinct_cards"),
        F.lit(None).cast("double").alias("decline_share"), "rules_version", "scored_at"))


def merchant_alert_rows(alerts: DataFrame) -> DataFrame:
    """Merchant alerts (rules.merchant_alerts) -> alert rows in the same shape as txn alerts."""
    return alerts.select(
        F.concat(F.lit("merchant:"), "merchant_id", F.lit(":"), "trigger_txn_id").alias("alert_id"),
        F.lit("merchant").alias("alert_type"), F.col("merchant_id").alias("entity_id"), "action",
        F.array("reason").alias("reasons"), "event_time",
        F.col("trigger_txn_id").alias("txn_id"), F.lit(None).cast("string").alias("card_id"),
        F.lit(None).cast("string").alias("customer_id"), "merchant_id", F.lit(None).cast("decimal(12,2)").alias("amount"),
        "card_ids", "distinct_cards", "decline_share", "rules_version", F.current_timestamp().alias("scored_at"))


def alert_records(alert_rows: DataFrame) -> DataFrame:
    """Alert rows -> (key, value) for alerts. Key = the alert's subject (card or merchant), #84."""
    return _kafka_records(alert_rows, F.col("entity_id"), ALERT_FIELDS)


def kafka_topics(spark: SparkSession, bootstrap: str) -> set[str]:
    """Topic names on the broker, via the Kafka client already on Spark's classpath."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", bootstrap)
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
    try:
        return set(admin.listTopics().names().get(TOPIC_CHECK_TIMEOUT_S, jvm.java.util.concurrent.TimeUnit.SECONDS))
    finally:
        admin.close()


class BatchWriter:
    """foreachBatch sink: one cached micro-batch -> transactions.scored + alerts (#86). Keeps run totals."""

    def __init__(self, bootstrap: str):
        self.bootstrap = bootstrap
        self.scored = 0
        self.by_action: dict[str, int] = {}

    def _write(self, records: DataFrame, topic: str) -> None:
        (records.write.format("kafka").option("kafka.bootstrap.servers", self.bootstrap).options(**SINK_OPTS)
         .option("topic", topic).save())

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        # persist (memory + disk): the stateful step runs once, both topics get the same rows and scored_at.
        # A crash between the two writes = scored now, alerts on the retry (late, not lost); the retry re-sends
        # scored with a NEW scored_at, so downstream keeps the first copy per txn_id (#87).
        batch = batch.withColumn("scored_at", F.current_timestamp()).persist()
        try:
            counts = {r["action"]: r["count"] for r in batch.groupBy("action").count().collect()}
            if not counts:
                return
            self._write(scored_records(batch), TOPIC_SCORED)
            self._write(alert_records(txn_alerts(batch)), TOPIC_ALERTS)
            self.scored += sum(counts.values())
            for k, v in counts.items():
                self.by_action[k] = self.by_action.get(k, 0) + v
        finally:
            batch.unpersist()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--follow", action="store_true", help="keep running instead of stopping at the end of the topic")
    ap.add_argument("--reset", action="store_true", help="delete checkpoints first (rescore everything)")
    ap.add_argument("--max-offsets", type=int, default=20000, help="max Kafka messages per micro-batch")
    ap.add_argument("--profiles", default="data/profiles")
    ap.add_argument("--checkpoint", default="checkpoints/score")
    ap.add_argument("--model", default="data/models/xgb-v1", help="shadow model (#95); scored without it if missing")
    args = ap.parse_args()

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    for sub in ("customer_category", "category"):
        if not os.path.exists(f"{args.profiles}/{sub}"):
            sys.exit(f"missing {args.profiles}/{sub}: run ingest.py, then profiles.py first")
    if args.reset and os.path.exists(args.checkpoint):
        shutil.rmtree(args.checkpoint)

    spark = (SparkSession.builder.appName("score")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.numRecentProgressUpdates", 100000)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    missing = {TOPIC_RAW, TOPIC_SCORED, TOPIC_ALERTS} - kafka_topics(spark, bootstrap)
    if missing:
        sys.exit(f"missing Kafka topics {sorted(missing)}: run `make topics`")
    report = BatchReport()
    spark.streams.addListener(report)

    cust = spark.read.parquet(f"{args.profiles}/customer_category")
    pop = spark.read.parquet(f"{args.profiles}/category")
    trigger = {"processingTime": FOLLOW_TRIGGER} if args.follow else {"availableNow": True}

    writer = BatchWriter(bootstrap)
    clean, _ = read_transactions(spark, max_offsets=args.max_offsets)
    model = os.path.abspath(args.model) if os.path.exists(f"{args.model}.json") else None
    if model:
        from streaming.rules import ShadowModel
        print(f"shadow model: {model} ({ShadowModel.check(model)})")   # fail fast on the driver, not in a task
    else:
        print("shadow model: none (model_score = null)")
    q_scored = (score(clean, cust, pop, model_path=model).writeStream.queryName("scored").foreachBatch(writer)
                .option("checkpointLocation", f"{args.checkpoint}/scored").trigger(**trigger).start())

    clean2, _ = read_transactions(spark, max_offsets=args.max_offsets)   # own source + state: the merchant view
    q_merchant = (alert_records(merchant_alert_rows(merchant_alerts(clean2))).writeStream.queryName("merchant")
                  .format("kafka").option("kafka.bootstrap.servers", bootstrap).options(**SINK_OPTS)
                  .option("topic", TOPIC_ALERTS)
                  .option("checkpointLocation", f"{args.checkpoint}/merchant").trigger(**trigger).start())

    queries = (q_scored, q_merchant)
    try:
        while any(q.isActive for q in queries):   # surface a failure in either query at once
            spark.streams.awaitAnyTermination()
            spark.streams.resetTerminated()
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
    dropped = sum(dropped_too_late(p) for p in q_scored.recentProgress)
    print(f"\nscored {writer.scored:,} txns -> {TOPIC_SCORED} | actions {dict(sorted(writer.by_action.items()))}")
    print(f"txn alerts -> {TOPIC_ALERTS}: {writer.scored - writer.by_action.get(ALLOW, 0):,} "
          f"(+ merchant alerts) | too late (dropped): {dropped:,}")
    spark.streams.removeListener(report)   # else a last async progress event hits a closed Python side
    spark.stop()


if __name__ == "__main__":
    main()
