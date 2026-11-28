"""Read the pipeline's topics into pandas with a Spark batch read (2.08). Used by evaluation/ and ml/ only."""

from __future__ import annotations

import json
import os

import pandas as pd
from pyspark.sql import SparkSession

from streaming.schemas import TOPIC_ALERTS, TOPIC_LABELS, TOPIC_RAW, TOPIC_SCORED

TS_COLS = ("event_time", "kafka_ts", "scored_at", "label_time")


def spark_session(app: str) -> SparkSession:
    s = SparkSession.builder.appName(app).config("spark.sql.session.timeZone", "UTC").getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def read_topic(spark: SparkSession, topic: str) -> pd.DataFrame:
    """Every message of a topic (from the start), one row each, in (partition, offset) order. Bad JSON is skipped."""
    rows = (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
            .option("subscribe", topic).option("startingOffsets", "earliest").option("endingOffsets", "latest")
            .load().selectExpr("partition", "offset", "CAST(value AS STRING) AS v")
            .orderBy("partition", "offset").collect())
    records = []
    for r in rows:
        try:
            d = json.loads(r["v"])
        except ValueError:
            continue
        if isinstance(d, dict):
            records.append({**d, "_partition": r["partition"], "_offset": r["offset"]})
    df = pd.DataFrame(records)
    for c in TS_COLS:
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True, errors="coerce").dt.tz_localize(None)
    if "amount" in df:
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
    return df


def first_copy(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """At-least-once topics (#87): keep the first copy per id by Kafka order."""
    return df.sort_values(["_partition", "_offset"]).drop_duplicates(key, keep="first") if len(df) else df


def load_all(spark: SparkSession) -> dict[str, pd.DataFrame]:
    raw = first_copy(read_topic(spark, TOPIC_RAW), "txn_id")
    return {"raw": raw,
            "scored": first_copy(read_topic(spark, TOPIC_SCORED), "txn_id"),
            "alerts": first_copy(read_topic(spark, TOPIC_ALERTS), "alert_id"),
            "labels": first_copy(read_topic(spark, TOPIC_LABELS), "txn_id")}


def day_index(ts: pd.Series, start: pd.Timestamp) -> pd.Series:
    """Day 1 = the first simulated day."""
    return (ts.dt.normalize() - start.normalize()).dt.days + 1


def eval_frame(raw: pd.DataFrame, decisions: pd.DataFrame, labels: pd.DataFrame) -> pd.DataFrame:
    """One row per raw txn: its decision (NaN if never scored) and its label (NaN if legit)."""
    cols = ["txn_id", "card_id", "customer_id", "merchant_id", "mcc", "amount", "channel", "status", "event_time"]
    df = raw[cols].merge(decisions[["txn_id", "action", "reasons"]], on="txn_id", how="left")
    df = df.merge(labels[["txn_id", "fraud_pattern", "attack_id"]], on="txn_id", how="left")
    df["reasons"] = df["reasons"].apply(lambda r: r if isinstance(r, list) else [])
    df["day"] = day_index(df["event_time"], df["event_time"].min())
    return df
