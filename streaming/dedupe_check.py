"""Run the dedupe step as a real stream over transactions.raw and check what it did (#65, #66).

Run: `make spark-dedupe` (first run or resume) / `make spark-dedupe ARGS=--reset` (start over).
Run it while the producer is idle: the stream and the batch parity read must see the same topic.

It processes everything currently in the topic in micro-batches of MAX_OFFSETS_PER_TRIGGER,
then stops (trigger availableNow). With the same checkpoint, the next run reads only new
messages and keeps the dedupe state, like a scoring job restarting.

Each micro-batch writes only its txn_ids to Parquet in the spark-work volume (one folder per
batch id, so a retried batch overwrites itself). Nothing big is collected to the driver: an
earlier in-memory sink filled the 1 GB driver heap and hung (#65).

The PASS checks are measured, not derived:
- every txn_id is written at most once, across all runs since the last reset;
- parity: the stream wrote exactly the unique good txn_ids a plain batch read of the topic
  finds. A txn the stream lost (e.g. dropped as late) fails this.
"""

import argparse
import shutil
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.dedupe import dedupe, split_corrupt
from streaming.schemas import TOPIC_RAW
from streaming.settings import (CHECKPOINT_ROOT, KAFKA_BOOTSTRAP_SERVERS, MAX_OFFSETS_PER_TRIGGER, OUT_ROOT,
                                WATERMARK_DELAY)
from streaming.spark_schemas import parse

JOB = "dedupe-check-v1"
CHECKPOINT = Path(CHECKPOINT_ROOT) / JOB
OUT = Path(OUT_ROOT) / JOB
PROGRESS_KEPT = 1000   # Spark keeps only this many progress reports per query; more batches = undercount


def read_raw_stream(spark: SparkSession) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", TOPIC_RAW)
            .option("startingOffsets", "earliest")   # first run only; after that the checkpoint decides
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .option("failOnDataLoss", "true")        # offsets gone (e.g. Kafka recreated) = stop, don't skip
            .load())


def expected_unique(spark: SparkSession) -> int:
    """Unique good txn_ids in the whole topic, by a plain batch read: what dedupe must produce."""
    raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
           .option("subscribe", TOPIC_RAW).option("startingOffsets", "earliest")
           .option("endingOffsets", "latest").load())
    good, _ = split_corrupt(parse(raw))
    return good.select("txn_id").distinct().count()


def run(df: DataFrame, name: str):
    """Process everything available, writing txn_ids per micro-batch, then stop."""
    def write(batch: DataFrame, batch_id: int) -> None:
        batch.select("txn_id").write.mode("overwrite").parquet(str(OUT / name / f"batch={batch_id}"))

    q = (df.writeStream.foreachBatch(write)
         .option("checkpointLocation", str(CHECKPOINT / name))
         .trigger(availableNow=True).start())
    q.awaitTermination()
    return q


def this_run(q) -> dict:
    progress = q.recentProgress
    if len(progress) >= PROGRESS_KEPT:
        raise RuntimeError(f"{len(progress)} micro-batches: Spark keeps only {PROGRESS_KEPT} progress "
                           "reports, so the counts would be wrong. Raise PROGRESS_KEPT.")
    ops = [op for p in progress for op in p.get("stateOperators", [])]
    return {"batches": sum(p["numInputRows"] > 0 for p in progress),
            "batch_ids": [p["batchId"] for p in progress],
            "input": sum(p["numInputRows"] for p in progress),
            "dropped_late": sum(op.get("numRowsDroppedByWatermark", 0) for op in ops),
            "state_rows": ops[-1]["numRowsTotal"] if ops else 0}


def stored(spark: SparkSession, name: str, batch_ids: list[int] | None = None) -> tuple[int, int]:
    """(rows, distinct txn_ids) written since the last reset, or only by the given batches."""
    path = OUT / name
    if not path.exists():
        return 0, 0
    df = spark.read.parquet(str(path))
    if batch_ids is not None:
        df = df.filter(F.col("batch").isin(batch_ids))
    r = df.agg(F.count("*").alias("n"), F.countDistinct("txn_id").alias("u")).first()
    return r["n"], r["u"]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--reset", action="store_true",
                    help="delete the checkpoint and output, then start from the earliest offset")
    args = ap.parse_args()
    if args.reset:
        for p in (CHECKPOINT, OUT):
            shutil.rmtree(p, ignore_errors=True)
        print(f"reset: {CHECKPOINT} and {OUT}")
    commits = CHECKPOINT / "deduped" / "commits"
    resumed = commits.exists() and any(commits.iterdir())   # a crashed first run leaves no commits

    spark = (SparkSession.builder.appName("dedupe-check")
             .config("spark.sql.streaming.numRecentProgressUpdates", PROGRESS_KEPT).getOrCreate())
    good, corrupt = split_corrupt(parse(read_raw_stream(spark)))
    q_good = run(dedupe(good), "deduped")
    q_bad = run(corrupt, "corrupt")

    t, b = this_run(q_good), this_run(q_bad)
    out_now, _ = stored(spark, "deduped", t["batch_ids"])
    bad_now, _ = stored(spark, "corrupt", b["batch_ids"])
    out_n, out_u = stored(spark, "deduped")
    bad_n, _ = stored(spark, "corrupt")
    expected = expected_unique(spark)
    # Not measured directly: Spark reports late drops, but not how many copies dedupe removed
    duplicates = t["input"] - bad_now - out_now - t["dropped_late"]

    print(f"\n{'resumed from checkpoint' if resumed else 'fresh start (earliest offset)'}: {CHECKPOINT}")
    print(f"this run:  read {t['input']:,} raw msgs in {t['batches']} micro-batches -> out {out_now:,}")
    print(f"           dropped as late (older than watermark) {t['dropped_late']:,} | corrupt {bad_now:,} "
          f"| duplicates removed (derived) {duplicates:,}")
    print(f"           txn_ids still in dedupe state: {t['state_rows']:,}  (the last {WATERMARK_DELAY} of event time)")
    print(f"all runs since reset:  out {out_n:,} txns, {out_u:,} unique | corrupt set aside {bad_n:,}")
    print(f"batch read of the topic: {expected:,} unique good txn_ids")
    if t["dropped_late"] and not resumed:
        print(f"WARNING: {t['dropped_late']:,} rows dropped as late on a fresh run: originals, not replays. "
              f"Late beyond {WATERMARK_DELAY}, or a partition fell behind.")

    checks = {
        "every txn_id written at most once, across all runs since reset": out_n == out_u,
        "parity: stream wrote every unique good txn_id in the topic, no more, no less": out_u == expected,
    }
    print()
    for name, ok in checks.items():
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    spark.stop()
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
