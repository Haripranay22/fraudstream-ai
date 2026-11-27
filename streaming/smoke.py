"""2.01 smoke test: Spark reads transactions.raw and prints it. Proves the Spark <-> Kafka wiring.

Run: make spark                      (reads everything in the topic, then stops)
     make spark ARGS=--follow        (keeps running, prints new messages as they arrive; Ctrl+C to stop)

No parsing yet: the value is shown as a raw JSON string. Schema + parsing come in 2.03.
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.schemas import TOPIC_RAW


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--follow", action="store_true", help="keep running instead of stopping at the end of the topic")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("smoke").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
           .option("subscribe", TOPIC_RAW)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 20000)   # small micro-batches, so you see several
           .load())

    # Kafka gives bytes + metadata. `timestamp` is ARRIVAL time, not event_time (#58).
    rows = raw.select(F.col("key").cast("string").alias("card_id"),
                      "partition", "offset",
                      F.col("timestamp").alias("kafka_ts"),
                      F.col("value").cast("string").alias("json"))

    query = (rows.writeStream.format("console")
             .option("truncate", False).option("numRows", 5)
             .trigger(**({"processingTime": "5 seconds"} if args.follow else {"availableNow": True}))
             .start())
    query.awaitTermination()
    print(f"batches: {len(query.recentProgress)} | rows read: {sum(p['numInputRows'] for p in query.recentProgress):,}")


if __name__ == "__main__":
    main()
