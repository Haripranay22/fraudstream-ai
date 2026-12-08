"""streaming/score_stream.py on a real stream: the Spark plumbing around rules.py (#73).

A file stream stands in for Kafka (as in test_dedupe.py). Each step drops a file and runs it as
its own micro-batch, so state has to survive between batches. The rules themselves are tested in
tests/test_rules.py; here: state across batches, the chained customer -> merchant steps,
duplicates, and restart from a checkpoint.
"""

import json
from itertools import count

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streaming import rules  # noqa: E402
from streaming.dedupe import dedupe, split_corrupt  # noqa: E402
from streaming.score_stream import ROCKSDB, score  # noqa: E402
from streaming.spark_schemas import parse  # noqa: E402

NORMS = {"5411": 60.0, "5815": 10.0}
_ids = count()


def txn(txn_id, mmss, card="card_1", customer="c1", merchant="m1", amount=20.0, status="approved"):
    """mmss = "MM:SS" after 10:00 on 2026-09-01 (UTC)."""
    return json.dumps({"txn_id": txn_id, "card_id": card, "customer_id": customer, "merchant_id": merchant,
                       "mcc": "5815", "amount": amount, "currency": "USD", "channel": "online",
                       "lat": None, "lon": None, "status": status, "event_time": f"2026-09-01T10:{mmss}Z"})


@pytest.fixture(scope="module", autouse=True)
def rocksdb(spark):
    old = spark.conf.get("spark.sql.streaming.stateStore.providerClass", None)
    spark.conf.set("spark.sql.streaming.stateStore.providerClass", ROCKSDB)
    yield
    if old:
        spark.conf.set("spark.sql.streaming.stateStore.providerClass", old)
    else:
        spark.conf.unset("spark.sql.streaming.stateStore.providerClass")


class Scorer:
    """parse -> dedupe -> score, written to Parquet (resumable, unlike the memory sink)."""

    def __init__(self, spark, tmp_path, src=None, ck=None, out=None):
        n = next(_ids)
        self.spark = spark
        self.src = src or tmp_path / f"in_{n}"
        self.src.mkdir(exist_ok=True)
        self.ck, self.out = ck or tmp_path / f"ck_{n}", out or tmp_path / f"out_{n}"
        lines = spark.readStream.text(str(self.src))
        kafka_like = lines.select(
            F.lit("k").cast("binary").alias("key"), F.col("value").cast("binary").alias("value"),
            F.lit(0).alias("partition"), F.lit(0).cast("long").alias("offset"),
            F.current_timestamp().alias("timestamp"))
        good, _ = split_corrupt(parse(kafka_like, max_future_s=None))   # test times are in the past
        scored = score(dedupe(good), NORMS).withColumn("codes", F.array_join("reason_codes", ","))
        self.q = (scored.select("txn_id", "codes", "severity").writeStream.format("parquet")
                  .option("path", str(self.out)).option("checkpointLocation", str(self.ck)).start())
        self.step = len(list(self.src.glob("*.txt")))

    def send(self, *lines):
        self.step += 1
        (self.src / f"{self.step:03d}.txt").write_text("\n".join(lines) + "\n")
        self.q.processAllAvailable()

    def codes(self):
        rows = self.spark.read.parquet(str(self.out)).collect()
        return {r["txn_id"]: (r["codes"], r["severity"]) for r in rows}

    def stop(self):
        self.q.stop()


def test_velocity_state_survives_between_micro_batches(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(txn("a", "00:00"), txn("b", "01:00"))
    s.send(txn("c", "02:00"), txn("d", "03:00"))
    s.send(txn("e", "04:00"))
    s.stop()
    assert s.codes()["e"] == (rules.VELOCITY_BURST, "high")
    assert s.codes()["d"] == ("", None)


def test_merchant_step_sees_cards_of_different_customers(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(*[txn(f"p{i}", f"0{i}:00", card=f"card_{i}", customer=f"c{i}", amount=1.0, status="declined")
             for i in range(5)])
    s.stop()
    out = s.codes()
    assert out["p4"] == (rules.CARD_TESTING_MERCHANT, "high")
    assert out["p3"] == ("", None)


def test_codes_from_both_steps_are_merged(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    # card_0 probes twice (1 declined) -> CARD_TESTING_CARD; 4 more cards decline -> merchant rule too
    s.send(txn("x0", "00:00", amount=1.0, status="declined"),
           *[txn(f"o{i}", f"0{i}:30", card=f"card_{i}", customer=f"c{i}", amount=1.0, status="declined")
             for i in range(2, 6)])
    s.send(txn("x1", "06:00", amount=2.0))
    s.stop()
    assert s.codes()["x1"] == (f"{rules.CARD_TESTING_CARD},{rules.CARD_TESTING_MERCHANT}", "high")


def test_a_duplicate_is_scored_once_and_does_not_count_twice(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(*[txn(t, f"0{i}:00") for i, t in enumerate("abcd")])
    s.send(*[txn(t, f"0{i}:00") for i, t in enumerate("abcd")])   # producer resend (#47)
    s.stop()
    out = s.codes()
    assert len(spark.read.parquet(str(s.out)).collect()) == 4
    assert all(c == ("", None) for c in out.values())            # 4 txns, not 8: no burst


def test_restart_from_checkpoint_keeps_rule_state(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(txn("a", "00:00"), txn("b", "01:00"), txn("c", "02:00"), txn("d", "03:00"))
    s.stop()
    again = Scorer(spark, tmp_path, src=s.src, ck=s.ck, out=s.out)
    again.send(txn("e", "04:00"))
    again.stop()
    assert again.codes()["e"] == (rules.VELOCITY_BURST, "high")


def at(txn_id, hhmmss, **fields):
    """Any txn at HH:MM:SS on 2026-09-01; fields override the online defaults."""
    base = {"txn_id": txn_id, "card_id": "card_1", "customer_id": "c1", "merchant_id": "m1", "mcc": "5815",
            "amount": 20.0, "currency": "USD", "channel": "online", "lat": None, "lon": None,
            "status": "approved", "event_time": f"2026-09-01T{hhmmss}Z"}
    return json.dumps({**base, **fields})


def test_in_store_travel_and_amount_spike_through_spark(spark, tmp_path):
    """The pandas hand-over: null lat/lon of online txns, real coordinates, epoch event_time, norms."""
    s = Scorer(spark, tmp_path)
    nyc = {"channel": "in_store", "lat": 40.71, "lon": -74.01, "mcc": "5411"}
    la = {"channel": "in_store", "lat": 34.05, "lon": -118.24, "mcc": "5411"}
    s.send(at("home", "10:00:00", **nyc), at("online", "10:10:00"),          # online between: ignored
           at("far", "11:00:00", **la),                                       # 3,940 km in 1 h
           at("big", "12:00:00", mcc="5411", amount=400.0))                   # 6.7x the 5411 norm of 60
    s.stop()
    out = s.codes()
    assert out["home"] == ("", None) and out["online"] == ("", None)
    assert out["far"] == (rules.IMPOSSIBLE_TRAVEL, "high")
    assert out["big"] == (rules.AMOUNT_SPIKE, "medium")


def test_a_late_txn_in_a_later_batch_is_scored_with_earlier_history(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(at("a", "10:00:00"), at("b", "10:01:00"), at("c", "10:02:00"), at("d", "10:03:00"),
           at("now", "12:00:00"))                                     # watermark -> 09:00
    s.send(at("late", "10:04:00"))                                    # 1 h 56 min late, 5th in 5 min
    s.stop()
    assert s.codes()["late"] == (rules.VELOCITY_BURST, "high")


def test_a_txn_older_than_the_watermark_is_dropped_not_scored(spark, tmp_path):
    s = Scorer(spark, tmp_path)
    s.send(at("now", "14:00:00"))                                     # watermark -> 11:00
    s.send(at("next", "14:00:01"))
    s.send(at("too_late", "10:59:00"))
    s.stop()
    assert set(s.codes()) == {"now", "next"}
