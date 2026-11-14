"""streaming/spark_schemas.py + eval_schemas.py: the contract, parsing, and bad messages (#61-#63).

Bad input must never crash parse() or vanish: it's kept and flagged `_corrupt`.
Times are compared as epoch millis, so the tests don't depend on Python's time zone.
"""

import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streaming.eval_schemas import LABEL_REQUIRED, LABEL_SCHEMA  # noqa: E402
from streaming.schemas import LABEL_FIELDS, RAW_FIELDS  # noqa: E402
from streaming.spark_schemas import RAW_REQUIRED, RAW_SCHEMA, parse  # noqa: E402

TXN = {"txn_id": "t1", "card_id": "card_1", "customer_id": "cust_1", "merchant_id": "m1", "mcc": "0742",
       "amount": 12.5, "currency": "USD", "channel": "online", "lat": None, "lon": None,
       "status": "approved", "event_time": "2026-09-01T00:37:39.612Z"}
LABEL = {"txn_id": "t1", "fraud_pattern": "card_testing", "attack_id": "a1", "attack_seq": 3,
         "label_time": "2026-09-04T05:18:42.908Z"}
SENT_AT = datetime(2026, 11, 13, 9, 0, 0, tzinfo=timezone.utc)   # Kafka timestamp: weeks after the swipe


def ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def kafka_rows(spark, values, key="card_1"):
    """A DataFrame shaped like Spark's Kafka source. A value of None is a tombstone."""
    rows = [(key.encode() if key else None, None if v is None else v.encode(), "transactions.raw", 0, i, SENT_AT)
            for i, v in enumerate(values)]
    return spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, "
                                       "offset long, timestamp timestamp")


def parsed(spark, values, **kw):
    df = parse(kafka_rows(spark, values, **kw))
    return df.withColumn("_ev_ms", F.unix_millis("event_time")).orderBy("offset").collect()


def txn(**changes):
    return json.dumps({**TXN, **changes})


# ---- contract ----------------------------------------------------------------

def test_raw_schema_matches_the_contract_names_and_types():
    assert tuple(f.name for f in RAW_SCHEMA) == RAW_FIELDS
    types = {f.name: f.dataType.simpleString() for f in RAW_SCHEMA}
    assert types == {"txn_id": "string", "card_id": "string", "customer_id": "string", "merchant_id": "string",
                     "mcc": "string", "amount": "double", "currency": "string", "channel": "string",
                     "lat": "double", "lon": "double", "status": "string", "event_time": "string"}


def test_label_schema_matches_the_contract_names_and_types():
    assert tuple(f.name for f in LABEL_SCHEMA) == LABEL_FIELDS
    assert {f.name: f.dataType.simpleString() for f in LABEL_SCHEMA}["attack_seq"] == "int"


def test_required_fields_exist():
    assert set(RAW_REQUIRED) <= set(RAW_FIELDS) and set(LABEL_REQUIRED) <= set(LABEL_FIELDS)


# ---- good messages -----------------------------------------------------------

def test_online_txn_parses_with_types(spark):
    row = parsed(spark, [txn()])[0]
    assert row["txn_id"] == "t1" and row["amount"] == 12.5
    assert row["mcc"] == "0742"                       # stays a string with its leading 0
    assert row["lat"] is None and row["lon"] is None  # online: no location
    assert row["_corrupt"] is False and row["_raw"] is None
    assert row["_key"] == "card_1" and row["partition"] == 0 and row["offset"] == 0


def test_in_store_txn_keeps_coordinates_including_zero(spark):
    row = parsed(spark, [txn(channel="in_store", lat=0.0, lon=-73.99)])[0]
    assert row["lat"] == 0.0 and row["lon"] == -73.99   # 0.0 is a real value, not null


def test_event_time_comes_from_the_payload_not_kafka(spark):
    row = parse(kafka_rows(spark, [txn()])).select(
        F.unix_millis("event_time").alias("ev"), F.unix_millis("kafka_time").alias("k")).first()
    assert row["ev"] == ms("2026-09-01T00:37:39.612Z")
    assert row["k"] == int(SENT_AT.timestamp() * 1000)


@pytest.mark.parametrize("value, expected", [
    ("2026-09-01T00:37:39.612Z", "2026-09-01T00:37:39.612Z"),
    ("2026-09-01T00:37:39Z", "2026-09-01T00:37:39Z"),              # no millis
    ("2026-09-01T02:37:39.612+02:00", "2026-09-01T00:37:39.612Z"),  # offset converted to UTC
    ("2026-09-01T00:37:39.612", "2026-09-01T00:37:39.612Z"),       # no zone: read as UTC (session zone)
])
def test_event_time_formats(spark, value, expected):
    row = parsed(spark, [txn(event_time=value)])[0]
    assert row["_ev_ms"] == ms(expected) and row["_corrupt"] is False


def test_label_parses_with_types(spark):
    row = parse(kafka_rows(spark, [json.dumps(LABEL)], key="t1"), LABEL_SCHEMA, "label_time", LABEL_REQUIRED) \
        .select("*", F.unix_millis("label_time").alias("lt")).first()
    assert row["attack_seq"] == 3 and row["fraud_pattern"] == "card_testing"
    assert row["lt"] == ms(LABEL["label_time"]) and row["_corrupt"] is False


# ---- bad messages: kept, flagged, never a crash -------------------------------

@pytest.mark.parametrize("bad", ["not json", "", '{"txn_id": "t1", "amount": 5', "[1, 2]", "42", "null"])
def test_unreadable_json_is_flagged_and_kept(spark, bad):
    rows = parsed(spark, [bad, txn()])
    assert len(rows) == 2                               # nothing is dropped
    assert rows[0]["_corrupt"] is True and rows[0]["_raw"] == bad
    assert rows[1]["_corrupt"] is False


@pytest.mark.parametrize("bad_time", ["yesterday", 1788223059, "2026-13-45T99:00:00Z", None])
def test_bad_event_time_is_null_and_corrupt_not_a_crash(spark, bad_time):
    """#62: Spark 4's ANSI to_timestamp threw here, which would crash-loop a stream."""
    row = parsed(spark, [txn(event_time=bad_time)])[0]
    assert row["event_time"] is None and row["_corrupt"] is True and row["_raw"] is not None


@pytest.mark.parametrize("field", RAW_REQUIRED)
@pytest.mark.parametrize("value", [None, "missing"])
def test_missing_required_field_is_corrupt(spark, field, value):
    msg = {k: v for k, v in TXN.items() if not (value == "missing" and k == field)}
    if value is None:
        msg[field] = None
    assert parsed(spark, [json.dumps(msg)])[0]["_corrupt"] is True


@pytest.mark.parametrize("field", ["txn_id", "card_id"])
def test_blank_id_is_corrupt(spark, field):
    assert parsed(spark, [txn(**{field: "  "})])[0]["_corrupt"] is True


def test_wrong_typed_amount_is_corrupt(spark):
    """'lots' and even "12.5" (a string) don't fit DoubleType: amount is null, so the txn can't be scored."""
    rows = parsed(spark, [txn(amount="lots"), txn(amount="12.5")])
    assert all(r["amount"] is None and r["_corrupt"] is True for r in rows)


def test_optional_field_wrong_type_is_null_but_not_corrupt(spark):
    row = parsed(spark, [txn(channel="in_store", lat="north", lon=-73.99)])[0]
    assert row["lat"] is None and row["_corrupt"] is False   # still scoreable; travel rules see no location


def test_numeric_mcc_becomes_a_string_without_its_zero(spark):
    """Pinned quirk: from_json turns 742 into "742". The producer always sends strings ("0742")."""
    assert parsed(spark, [txn(mcc=742)])[0]["mcc"] == "742"


def test_tombstone_is_corrupt_and_keeps_its_key(spark):
    row = parsed(spark, [None])[0]
    assert row["_corrupt"] is True and row["_raw"] is None and row["_key"] == "card_1"


def test_extra_fields_are_ignored(spark):
    row = parsed(spark, [txn(fraud_pattern="card_testing")])[0]
    assert "fraud_pattern" not in row.asDict() and row["_corrupt"] is False


@pytest.mark.parametrize("event_time, corrupt", [
    ("2026-11-13T09:04:59Z", False),   # 5 min of clock drift is allowed (SENT_AT = 09:00)
    ("2026-11-13T09:05:01Z", True),    # later than kafka_time + 5 min: a broken clock
    ("2099-01-01T00:00:00Z", True),
])
def test_event_time_in_the_future_is_corrupt(spark, event_time, corrupt):
    """#66: one future txn would push the watermark ahead and every later txn would look late."""
    assert parsed(spark, [txn(event_time=event_time)])[0]["_corrupt"] is corrupt


def test_future_check_is_off_when_max_future_s_is_none(spark):
    df = parse(kafka_rows(spark, [txn(event_time="2099-01-01T00:00:00Z")]), max_future_s=None)
    assert df.first()["_corrupt"] is False


def test_no_kafka_timestamp_does_not_flag_future(spark):
    rows = [(b"card_1", txn().encode(), "t", 0, 0, None)]
    df = spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, "
                                     "offset long, timestamp timestamp")
    assert parse(df).first()["_corrupt"] is False
