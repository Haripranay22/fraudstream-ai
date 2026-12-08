"""Score transactions.raw with the fraud rules; write transactions.scored + alerts (Stage 2, #72, #73).

Run: `make spark-score` (runs until Ctrl+C) / `make spark-score ARGS=--once` (everything in the
topic, then stop) / `ARGS="--once --reset"` (forget checkpoint + norms, start from the earliest
offset). After a reset, transactions.scored gets a second copy of each txn: consumers keep the
last one per txn_id (at-least-once).

One query, one checkpoint (score-v1):
  Kafka -> parse -> split corrupt -> dedupe on txn_id (3 h watermark)
        -> per-customer state: velocity, travel, amount spike, card testing per card, cash-out
        -> per-merchant state: card testing across cards
        -> foreachBatch: every txn to transactions.scored, txns with a code to alerts

Rule logic lives in streaming/rules.py (pure Python). This file is only plumbing: it moves
rows in and out of transformWithStateInPandas, keeping each key's state as one JSON string.
The amount rule's cold-start norms are built once, from the first NORMS_PROFILE_DAYS of the
topic, and saved inside the checkpoint folder (#73).

Output order: transactions.scored is keyed by card_id, but within a partition messages are in
scoring order, not event_time order. Consumers sort by event_time and keep one row per txn_id.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import StringType, StructField, StructType

from streaming import rules
from streaming.dedupe import dedupe, split_corrupt
from streaming.kafka_io import read_raw_batch, read_raw_stream
from streaming.schemas import SCORED_FIELDS, TOPIC_ALERTS, TOPIC_SCORED
from streaming.settings import CHECKPOINT_ROOT, KAFKA_BOOTSTRAP_SERVERS, NORMS_PROFILE_DAYS
from streaming.spark_schemas import parse

JOB = "score-v1"                      # new version = new folder, when state or keys change (#65)
CHECKPOINT = Path(CHECKPOINT_ROOT) / JOB
# Inside the checkpoint folder: state learned under one norms table is wrong under another, so
# they live and die together (deleting the checkpoint = rebuilding the norms)
NORMS_PATH = CHECKPOINT / "mcc-norms.json"
TRIGGER = "5 seconds"
PROGRESS_KEPT = 1000
ROCKSDB = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"

# What the rules may see: an allowlist, never df.columns (no Kafka metadata, nothing label-like)
RULE_INPUT = ["txn_id", "card_id", "customer_id", "merchant_id", "mcc", "amount", "channel",
              "lat", "lon", "status", "event_time"]
PASS_THROUGH = RULE_INPUT + ["kafka_time"]          # kafka_time: latency only, not a rule input
STATE_SCHEMA = StructType([StructField("json", StringType())])
SEP = ","                             # codes never contain a comma
OUT_COLUMNS = PASS_THROUGH + ["codes", "severity"]


def build_norms(spark: SparkSession) -> dict[str, float]:
    """Mean approved amount per mcc over the first NORMS_PROFILE_DAYS of event time (#73).
    Refuses to build from less history than that: a partial table would be saved and reused."""
    good, _ = split_corrupt(parse(read_raw_batch(spark)))
    start, end = good.agg(F.min("event_time"), F.max("event_time")).first()
    if start is None or end - start < timedelta(days=NORMS_PROFILE_DAYS):
        raise SystemExit(f"transactions.raw holds {end - start if start else 'no'} of event time; the "
                         f"amount rule's norms need {NORMS_PROFILE_DAYS} days (#73). Produce data first.")
    cutoff = start + timedelta(days=NORMS_PROFILE_DAYS)
    rows = (good.dropDuplicates(["txn_id"])
            .filter((F.col("event_time") < F.lit(cutoff)) & (F.col("status") == "approved"))
            .groupBy("mcc").agg(F.round(F.avg("amount"), 2).alias("norm")).collect())
    return {r["mcc"]: r["norm"] for r in rows}


def load_norms(spark: SparkSession) -> dict[str, float]:
    if NORMS_PATH.exists():
        return json.loads(NORMS_PATH.read_text())
    norms = build_norms(spark)
    NORMS_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = NORMS_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(norms, indent=1, sort_keys=True))
    os.replace(tmp, NORMS_PATH)          # atomic: a crash mid-write can't leave half a file
    return norms


def _records(pdf: pd.DataFrame) -> list[dict]:
    """pandas rows -> rule inputs: epoch-second event_time, NaN coordinates -> None."""
    recs = pdf[RULE_INPUT].to_dict("records")
    for r in recs:
        # Arrow hands timestamps over naive, in the session time zone; pandas reads naive as UTC.
        # Correct only because spark.sql.session.timeZone = UTC (docker/spark-defaults.conf, #33).
        r["event_time"] = pd.Timestamp(r["event_time"]).timestamp()
        for c in ("lat", "lon"):
            if pd.isna(r[c]):
                r[c] = None
    return recs


class RuleStep(StatefulProcessor):
    """One stateful step for transformWithStateInPandas: load the key's JSON state, score all its
    rows in this micro-batch with a rules.score_* function, save the state, emit the rows with
    their codes so far. The last step also sets severity (rules.severity, #72)."""

    def __init__(self, score_fn, last: bool):
        self.score_fn, self.last = score_fn, last

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.state = handle.getValueState("rules", STATE_SCHEMA)

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        pdf = pd.concat(list(rows), ignore_index=True)
        old = json.loads(self.state.get()[0]) if self.state.exists() else None
        new, codes = self.score_fn(old, _records(pdf))
        self.state.update((json.dumps(new, separators=(",", ":")),))
        # step 1 (customer) gets raw rows, no "codes" yet; step 2 (merchant) adds to step 1's codes
        prior = pdf["codes"].fillna("").str.split(SEP) if "codes" in pdf else [[] for _ in range(len(pdf))]
        merged = [[c for c in list(p) + codes[t] if c] for p, t in zip(prior, pdf["txn_id"])]
        pdf["codes"] = [SEP.join(m) for m in merged]
        pdf["severity"] = [rules.severity(m) if self.last else None for m in merged]
        yield pdf[OUT_COLUMNS]

    def close(self) -> None:
        pass


def _customer_rules(norms: dict[str, float]):
    return lambda state, txns: rules.score_customer(state, txns, norms)


def score(deduped: DataFrame, norms: dict[str, float]) -> DataFrame:
    """Deduped txns -> the same rows + reason_codes (array) + severity. Two chained stateful steps;
    eventTimeColumnName hands the watermark on to the next step."""
    rows = deduped.select(*PASS_THROUGH)
    out_schema = StructType(rows.schema.fields + [StructField("codes", StringType()),
                                                  StructField("severity", StringType())])
    by_customer = rows.groupBy("customer_id").transformWithStateInPandas(
        RuleStep(_customer_rules(norms), last=False), out_schema, "Append", "None",
        eventTimeColumnName="event_time")
    by_merchant = by_customer.groupBy("merchant_id").transformWithStateInPandas(
        RuleStep(rules.score_merchant, last=True), out_schema, "Append", "None",
        eventTimeColumnName="event_time")
    codes = F.filter(F.split(F.col("codes"), F.lit(SEP)), lambda c: c != "")
    return by_merchant.withColumn("reason_codes", F.array_sort(codes)).drop("codes")


def to_kafka(df: DataFrame, topic: str) -> None:
    # ignoreNullFields false: every message carries every SCORED_FIELDS key (severity: null)
    value = F.to_json(F.struct(*[F.col(c) for c in SCORED_FIELDS]), {"ignoreNullFields": "false"})
    (df.select(F.col("card_id").alias("key"), value.alias("value"))
       .write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
       .option("kafka.acks", "all").option("kafka.enable.idempotence", "true")   # explicit, = client defaults
       .option("topic", topic).save())


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """Both sinks from one micro-batch. At-least-once: a retried batch writes again (#47)."""
    out = (batch.withColumnRenamed("kafka_time", "ingested_at")
           .withColumn("scored_at", F.current_timestamp())
           .select(*SCORED_FIELDS).persist())
    try:
        to_kafka(out, TOPIC_SCORED)
        to_kafka(out.filter(F.size("reason_codes") > 0), TOPIC_ALERTS)
    finally:
        out.unpersist()


def summary(q) -> None:
    progress = q.recentProgress
    if len(progress) >= PROGRESS_KEPT:
        print(f"WARNING: {len(progress)} micro-batches; Spark keeps only {PROGRESS_KEPT} reports: counts are partial")
    ops = [op for p in progress for op in p.get("stateOperators", [])]
    late = sum(op.get("numRowsDroppedByWatermark", 0) for op in ops)
    print(f"\nread {sum(p['numInputRows'] for p in progress):,} raw msgs in "
          f"{sum(p['numInputRows'] > 0 for p in progress)} micro-batches; dropped as late: {late:,}")
    if progress and progress[-1].get("stateOperators"):
        for op in progress[-1]["stateOperators"]:
            print(f"  state {op['operatorName']:<32} keys {op['numRowsTotal']:>7,}  "
                  f"memory {op['memoryUsedBytes'] / 1e6:6.1f} MB")
    if late:
        print("WARNING: txns dropped as late were never scored (#67)")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--once", action="store_true", help="process what is in the topic now, then stop")
    ap.add_argument("--reset", action="store_true", help="delete checkpoint + norms, start from the earliest offset")
    args = ap.parse_args()
    if args.reset:
        shutil.rmtree(CHECKPOINT, ignore_errors=True)    # norms included
        print(f"reset: {CHECKPOINT}")

    spark = (SparkSession.builder.appName(JOB)
             .config("spark.sql.streaming.numRecentProgressUpdates", PROGRESS_KEPT)
             # transformWithState needs RocksDB; state lives on disk, not in the driver heap
             .config("spark.sql.streaming.stateStore.providerClass", ROCKSDB).getOrCreate())
    norms = load_norms(spark)
    print(f"mcc norms ({NORMS_PATH}): {norms}")
    good, _corrupt = split_corrupt(parse(read_raw_stream(spark)))   # corrupt rows: counted by smoke_read
    w = (score(dedupe(good), norms).writeStream.foreachBatch(write_batch)
         .option("checkpointLocation", str(CHECKPOINT)))
    q = (w.trigger(availableNow=True) if args.once else w.trigger(processingTime=TRIGGER)).start()
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
    summary(q)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
