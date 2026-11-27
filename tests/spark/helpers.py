"""Shared test data for Spark tests: Kafka-shaped rows, and a folder of Parquet files that acts as a Kafka stream."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

KAFKA_SCHEMA = T.StructType([
    T.StructField("key", T.BinaryType()),
    T.StructField("value", T.BinaryType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("timestamp", T.TimestampType()),
])
ARRIVED = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)   # Kafka record timestamp of every test row


def txn(txn_id="t1", event_time="2026-09-10T13:05:07.123Z", **over):
    t = {"txn_id": txn_id, "card_id": "card_1", "customer_id": "cust_1", "merchant_id": "merch_1",
         "mcc": "5411", "amount": 12.34, "currency": "USD", "channel": "in_store",
         "lat": 40.7, "lon": -74.0, "status": "approved", "event_time": event_time}
    t.update(over)
    return t


def kafka_row(value, key="card_1", offset=0):
    body = value if isinstance(value, str) else json.dumps(value)
    return (key.encode() if key is not None else None, body.encode(), 0, offset, ARRIVED)


class FileStream:
    """Each push() writes one Parquet file = one micro-batch (maxFilesPerTrigger=1)."""

    def __init__(self, spark: SparkSession, root: Path):
        self.spark, self.root, self.src, self.n = spark, root, root / "src", 0
        self.src.mkdir()

    def stream(self) -> DataFrame:
        return self.spark.readStream.schema(KAFKA_SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(self.src))

    def push(self, *txns: dict) -> None:
        self.n += 1
        rows = [kafka_row(t, key=t["card_id"], offset=i) for i, t in enumerate(txns)]
        stage = self.root / f"stage_{self.n}"
        self.spark.createDataFrame(rows, KAFKA_SCHEMA).coalesce(1).write.parquet(str(stage))
        next(stage.glob("part-*.parquet")).rename(self.src / f"b{self.n:04d}.parquet")   # the source reads files, not folders
