"""2.05 nightly profiles (#74, option B): each customer's normal spend per category, as of the start of each day.

Run: make spark JOB=streaming/profiles.py     (after ingest.py has written data/ingest/)

Reads the clean txns (data/ingest/) and writes two tables, one snapshot per day:
  data/profiles/customer_category/   as_of_date, customer_id, mcc, cust_mean, cust_count
  data/profiles/category/            as_of_date, mcc, pop_mean       (cold-start fallback, #25)
A snapshot for day D uses approved txns with event_time BEFORE D only, so a txn is never compared with
itself or with its own future (point-in-time correct). In production this runs nightly (Airflow, Stage 4)
and builds tomorrow's snapshot; for a replay we build every day's snapshot at once.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def _daily(txns: DataFrame, keys: list[str]) -> DataFrame:
    return (txns.where(F.col("status") == "approved")   # declines aren't spending
            .withColumn("day", F.to_date("event_time"))
            .groupBy(*keys, "day")
            .agg(F.sum(F.col("amount").cast("double")).alias("day_sum"), F.count("*").alias("day_count")))


def _as_of(daily: DataFrame, keys: list[str], days: DataFrame) -> DataFrame:
    """Every (keys, as_of_date) with the running sum/count of all days strictly before as_of_date."""
    grid = daily.select(*keys).distinct().crossJoin(days)
    filled = grid.join(daily.withColumnRenamed("day", "as_of_date"), [*keys, "as_of_date"], "left").fillna(0, ["day_sum", "day_count"])
    before = Window.partitionBy(*keys).orderBy("as_of_date").rowsBetween(Window.unboundedPreceding, -1)
    return (filled
            .withColumn("hist_sum", F.sum("day_sum").over(before))
            .withColumn("hist_count", F.sum("day_count").over(before))
            .where(F.col("hist_count") > 0)
            .select(*keys, "as_of_date", "hist_sum", "hist_count"))


def build(txns: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(customer_category, category) snapshot tables from a batch DataFrame of clean txns."""
    bounds = txns.select(F.to_date(F.min("event_time")).alias("lo"), F.to_date(F.max("event_time")).alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", F.date_add("hi", 1))).alias("as_of_date"))

    cust = _as_of(_daily(txns, ["customer_id", "mcc"]), ["customer_id", "mcc"], days)
    cust = cust.select("as_of_date", "customer_id", "mcc",
                       (F.col("hist_sum") / F.col("hist_count")).alias("cust_mean"),
                       F.col("hist_count").cast("int").alias("cust_count"))
    pop = _as_of(_daily(txns, ["mcc"]), ["mcc"], days)
    pop = pop.select("as_of_date", "mcc", (F.col("hist_sum") / F.col("hist_count")).alias("pop_mean"))
    return cust, pop


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--txns", default="data/ingest")
    ap.add_argument("--out", default="data/profiles")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("profiles").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    cust, pop = build(spark.read.parquet(args.txns))
    cust.write.mode("overwrite").parquet(f"{args.out}/customer_category")
    pop.write.mode("overwrite").parquet(f"{args.out}/category")
    c = spark.read.parquet(f"{args.out}/customer_category")
    print(f"customer_category: {c.count():,} rows, {c.select('as_of_date').distinct().count()} days | "
          f"category: {spark.read.parquet(f'{args.out}/category').count():,} rows")


if __name__ == "__main__":
    main()
