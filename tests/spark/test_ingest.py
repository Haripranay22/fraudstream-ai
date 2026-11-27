"""2.03 ingest tests. Run in the Spark container: make spark-test (skipped by plain `make test`: no pyspark on the host)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from streaming.ingest import dedupe, invalid, parse, valid  # noqa: E402
from streaming.schemas import RAW_FIELDS  # noqa: E402

KAFKA_SCHEMA = T.StructType([
    T.StructField("key", T.BinaryType()),
    T.StructField("value", T.BinaryType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("timestamp", T.TimestampType()),
])
ARRIVED = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("test-ingest")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", 1)
         .config("spark.ui.enabled", False)
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def txn(txn_id="t1", event_time="2026-09-10T13:05:07.123Z", **over):
    t = {"txn_id": txn_id, "card_id": "card_1", "customer_id": "cust_1", "merchant_id": "merch_1",
         "mcc": "5411", "amount": 12.34, "currency": "USD", "channel": "in_store",
         "lat": 40.7, "lon": -74.0, "status": "approved", "event_time": event_time}
    t.update(over)
    return t


def kafka_row(value, key="card_1", offset=0):
    body = value if isinstance(value, str) else json.dumps(value)
    return (key.encode() if key is not None else None, body.encode(), 0, offset, ARRIVED)


def run_parse(spark, *rows):
    df = spark.createDataFrame([kafka_row(v, **kw) for v, kw in rows], KAFKA_SCHEMA)
    return parse(df).collect()


def error_of(spark, value, **kw):
    return run_parse(spark, (value, kw))[0]["error"]


# ---- parsing + validation ----------------------------------------------------

def test_valid_message_is_parsed_with_exact_types(spark):
    r = run_parse(spark, (txn(), {}))[0]
    assert r["error"] is None
    assert r["amount"] == Decimal("12.34")                        # Decimal, not float (#69)
    assert r["event_time"] == datetime(2026, 9, 10, 13, 5, 7, 123000)   # UTC (session time zone)
    assert r["partition"] == 0 and r["offset"] == 0 and r["kafka_ts"] is not None


def test_online_txn_with_null_location_is_valid(spark):
    assert error_of(spark, txn(channel="online", lat=None, lon=None)) is None


@pytest.mark.parametrize("amount", [0.01, 5, 12.3, 2999.99])
def test_amounts_with_up_to_2_decimals_are_valid(spark, amount):
    assert error_of(spark, txn(amount=amount)) is None


@pytest.mark.parametrize("value, expected", [
    ("not json at all", "not_json"),
    ("[1, 2, 3]", "not_json"),                                    # JSON, but not an object
    (txn(fraud_pattern="velocity_burst"), "schema_mismatch"),     # a leaked label field (#41)
    ({k: v for k, v in txn().items() if k != "status"}, "schema_mismatch"),
    (txn(amount="abc"), "null_or_bad_type"),
    (txn(merchant_id=None), "null_or_bad_type"),
    (txn(event_time="2026-09-10 13:05:07"), "bad_event_time"),   # no T, no Z
    (txn(event_time="2026-09-10T13:05:07Z"), "bad_event_time"),   # producer always sends millis
    (txn(event_time="2026-11-27T13:00:01.000Z"), "future_event_time"),   # > send time (12:00) + 1 h (#71)
    (txn(channel="atm"), "bad_value"),
    (txn(status="pending"), "bad_value"),
    (txn(amount=0), "bad_value"),
    (txn(amount=-5), "bad_value"),
    (txn(amount=12.345), "bad_value"),                            # fractional cents, not rounded (#73)
    (txn(amount=99999999999999.99), "bad_value"),                 # too big for Decimal(12,2)
    (txn(amount=float("nan")), "not_json"),                       # json.dumps writes NaN: not valid JSON
    (txn(txn_id=""), "bad_value"),
    (txn(merchant_id="  "), "bad_value"),
    (txn(lat=None), "bad_value"),                                 # in-store needs a location
    (txn(lat=999.0), "bad_value"),
    (txn(lon=-181.0), "bad_value"),
])
def test_invalid_messages_get_a_reason(spark, value, expected):
    assert error_of(spark, value) == expected


def test_event_time_exactly_at_the_skew_is_valid(spark):
    assert error_of(spark, txn(event_time="2026-11-27T13:00:00.000Z")) is None   # send 12:00 + 1 h


def test_key_must_equal_card_id(spark):
    assert error_of(spark, txn(), key="card_2") == "key_mismatch"
    assert error_of(spark, txn(), key=None) == "key_mismatch"


def test_valid_and_invalid_split_the_stream(spark):
    df = spark.createDataFrame([kafka_row(txn(), offset=0), kafka_row("garbage", offset=1)], KAFKA_SCHEMA)
    parsed = parse(df)
    good, bad = valid(parsed).collect(), invalid(parsed).collect()
    assert [r["txn_id"] for r in good] == ["t1"]
    assert set(good[0].asDict()) == set(RAW_FIELDS) | {"partition", "offset", "kafka_ts"}   # no raw_json/error
    assert [(r["error"], r["raw_json"], r["offset"]) for r in bad] == [("not_json", "garbage", 1)]


# ---- dedupe + watermark, on a real stream -------------------------------------

def test_stream_drops_duplicates_and_too_late_rows(spark, tmp_path):
    """Parquet files in a folder stand in for Kafka micro-batches: each file = one batch."""
    src = tmp_path / "src"
    src.mkdir()
    stream = parse(spark.readStream.schema(KAFKA_SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(src)))
    q = (dedupe(valid(stream)).writeStream.format("memory").queryName("deduped")
         .outputMode("append").option("checkpointLocation", str(tmp_path / "ckpt")).start())

    def batch(name, *txns):
        rows = [kafka_row(t, offset=i) for i, t in enumerate(txns)]
        stage = tmp_path / f"stage_{name}"
        spark.createDataFrame(rows, KAFKA_SCHEMA).coalesce(1).write.parquet(str(stage))
        for part in stage.glob("part-*.parquet"):   # the file source reads files, not sub-folders
            part.rename(src / f"{name}.parquet")
        q.processAllAvailable()

    try:
        # batch 1: t1 twice in the same batch, plus t2 one hour later -> watermark = 10:50
        batch("b1", txn("t1", "2026-09-10T10:00:00.000Z"), txn("t1", "2026-09-10T10:00:00.000Z"),
              txn("t2", "2026-09-10T11:00:00.000Z"))
        # batch 2: t2 again (same event_time: a producer re-send), t3 at 10:55 (late, but within 10 min),
        #          t4 at 10:30 (older than the 10:50 watermark -> dropped, #66)
        batch("b2", txn("t2", "2026-09-10T11:00:00.000Z"), txn("t3", "2026-09-10T10:55:00.000Z"),
              txn("t4", "2026-09-10T10:30:00.000Z"))
        got = sorted(r["txn_id"] for r in spark.sql("select txn_id from deduped").collect())
        dropped = sum(op.numRowsDroppedByWatermark for p in q.recentProgress for op in p.stateOperators)
    finally:
        q.stop()
    assert got == ["t1", "t2", "t3"]
    assert dropped == 1


def test_duplicate_with_a_different_event_time_is_dropped_while_in_state(spark, tmp_path):
    """Dedupe is on txn_id alone: a second copy with another event_time is dropped while t1 is still in state."""
    src = tmp_path / "src"
    src.mkdir()
    stream = parse(spark.readStream.schema(KAFKA_SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(src)))
    q = (dedupe(valid(stream)).writeStream.format("memory").queryName("deduped_et")
         .outputMode("append").option("checkpointLocation", str(tmp_path / "ckpt")).start())
    try:
        for name, t in (("b1", txn("t1", "2026-09-10T10:00:00.000Z")),
                        ("b2", txn("t1", "2026-09-10T10:05:00.000Z", amount=99.0))):   # watermark 09:50: not late
            stage = tmp_path / f"stage_{name}"
            spark.createDataFrame([kafka_row(t)], KAFKA_SCHEMA).coalesce(1).write.parquet(str(stage))
            next(stage.glob("part-*.parquet")).rename(src / f"{name}.parquet")
            q.processAllAvailable()
        got = [(r["txn_id"], r["amount"]) for r in spark.sql("select txn_id, amount from deduped_et").collect()]
        dropped = sum(op.numRowsDroppedByWatermark for p in q.recentProgress for op in p.stateOperators)
    finally:
        q.stop()
    assert got == [("t1", Decimal("12.34"))]   # first copy wins
    assert dropped == 0                          # dropped as a duplicate, not as too late
