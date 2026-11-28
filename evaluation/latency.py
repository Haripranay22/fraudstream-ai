"""2.11 decision latency from transactions.scored (#96): scored_at - kafka_ts, per txn.

Run during/after a PACED replay (producer at --speed 600, score_stream.py --follow):
  make spark JOB=evaluation/latency.py
kafka_ts = when the raw message reached Kafka (producer send, wall clock); scored_at = current_timestamp() of
the micro-batch, which Spark fixes when the batch STARTS. So this measures Kafka in -> the start of the batch
that scores it (waiting for the next 5 s trigger + any backlog); the batch's own compute + write (~1-3 s) come
on top. It excludes the swipe -> producer hop and the alert consumer. event_time can't be used: the generator's clock is
simulated (#31). A --speed max load measures backlog draining, not latency: the script refuses it.
"""

from __future__ import annotations

import argparse

import numpy as np

from evaluation.load import first_copy, read_topic, spark_session
from streaming.schemas import TOPIC_SCORED


def percentiles(seconds: np.ndarray) -> dict[str, float]:
    return {f"p{q}": float(np.percentile(seconds, q)) for q in (50, 95, 99)} | {"max": float(seconds.max())}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-p50-s", type=float, default=60.0, help="refuse to report above this (a backlog, not latency)")
    args = ap.parse_args()

    spark = spark_session("latency")
    scored = first_copy(read_topic(spark, TOPIC_SCORED), "txn_id")
    lat = (scored["scored_at"] - scored["kafka_ts"]).dt.total_seconds().to_numpy()
    lat = lat[~np.isnan(lat)]
    if not len(lat):
        raise SystemExit("transactions.scored is empty: run a paced replay with score_stream.py --follow first")
    stats = percentiles(lat)
    span_s = (scored["kafka_ts"].max() - scored["kafka_ts"].min()).total_seconds()
    print(f"txns {len(lat):,} over {span_s / 60:.1f} min of wall clock ({len(lat) / max(span_s, 1):.1f} txn/s)")
    if stats["p50"] > args.max_p50_s:
        print(f"p50 = {stats['p50']:.0f} s: this run drained a backlog (e.g. --speed max). Re-run paced.")
    else:
        print("latency (Kafka in -> start of the scoring batch): " + " | ".join(f"{k} {v:.2f} s" for k, v in stats.items()))
    spark.stop()


if __name__ == "__main__":
    main()
