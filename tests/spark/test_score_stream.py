"""2.06: Kafka records for transactions.scored + alerts (make spark-test). The Kafka write itself is checked live."""

from __future__ import annotations

import json
from datetime import date

import pytest
from pyspark.sql import functions as F

from streaming.ingest import dedupe, parse, valid
from streaming.rules import merchant_alerts, score
from streaming.schemas import ALERT_FIELDS, SCORED_FIELDS
from streaming.score_stream import alert_records, merchant_alert_rows, scored_records, txn_alerts
from tests.spark.helpers import FileStream, txn

LA = {"lat": 34.05, "lon": -118.24}


def stream_to_table(spark, tmp_path, df_fn, *batches):
    """Run a stream into a memory table and return it as a batch DataFrame."""
    fs = FileStream(spark, tmp_path)
    name = f"t_{tmp_path.name}".replace("-", "_")
    q = (df_fn(dedupe(valid(parse(fs.stream())))).writeStream.format("memory").queryName(name)
         .outputMode("append").option("checkpointLocation", str(tmp_path / "ckpt")).start())
    try:
        for b in batches:
            fs.push(*b)
            q.processAllAvailable()
    finally:
        q.stop()
    return spark.table(name)


@pytest.fixture
def scored(spark, tmp_path):
    cust = spark.createDataFrame([(date(2026, 9, 10), "cust_1", "5411", 50.0, 10)],
                                 "as_of_date date, customer_id string, mcc string, cust_mean double, cust_count int")
    pop = spark.createDataFrame([(date(2026, 9, 10), "5411", 60.0)], "as_of_date date, mcc string, pop_mean double")
    df = stream_to_table(spark, tmp_path, lambda s: score(s, cust, pop),
                         [txn("home", "2026-09-10T10:00:00.000Z"),
                          txn("far", "2026-09-10T10:40:00.000Z", **LA),
                          txn("web", "2026-09-10T11:00:00.000Z", channel="online", lat=None, lon=None)])
    return df.withColumn("scored_at", F.current_timestamp())


def test_scored_record_has_exactly_the_scored_fields(scored):
    recs = {json.loads(r["value"])["txn_id"]: (r["key"], json.loads(r["value"])) for r in scored_records(scored).collect()}
    assert set(recs) == {"home", "far", "web"}                       # allow included (#83)
    key, far = recs["far"]
    assert key == "card_1" and tuple(far) == SCORED_FIELDS
    assert far["action"] == "decline" and far["reasons"] == ["IMPOSSIBLE_TRAVEL"]
    assert far["event_time"] == "2026-09-10T10:40:00.000Z" and far["amount"] == 12.34
    assert recs["web"][1]["lat"] is None and "lat" in recs["web"][1]   # nulls kept, not dropped
    assert not {"fraud_pattern", "attack_id", "label_time"} & set(far)


def test_only_non_allow_txns_become_alerts(scored):
    recs = [json.loads(r["value"]) for r in alert_records(txn_alerts(scored)).collect()]
    assert [r["alert_id"] for r in recs] == ["txn:far"]
    a = recs[0]
    assert tuple(a) == ALERT_FIELDS and a["alert_type"] == "txn" and a["entity_id"] == "card_1"
    assert a["card_ids"] is None and a["action"] == "decline"


def test_merchant_alert_record(spark, tmp_path):
    probes = [txn(f"p{i}", f"2026-09-10T10:{i:02d}:00.000Z", card_id=f"card_{i}", amount=1.0, channel="online",
                  lat=None, lon=None, merchant_id="m_bad", status="declined") for i in range(8)]
    df = stream_to_table(spark, tmp_path, merchant_alerts, probes)
    rows = alert_records(merchant_alert_rows(df)).collect()
    assert len(rows) == 1
    key, a = rows[0]["key"], json.loads(rows[0]["value"])
    assert key == "m_bad" and tuple(a) == ALERT_FIELDS
    assert a["alert_id"] == "merchant:m_bad:p7" and a["alert_type"] == "merchant" and a["txn_id"] == "p7"
    assert a["reasons"] == ["CARD_TEST_MERCHANT"] and len(a["card_ids"]) == 8 and a["card_id"] is None


def test_alert_ids_are_deterministic(scored):
    once = [r["value"] for r in alert_records(txn_alerts(scored)).collect()]
    again = [r["value"] for r in alert_records(txn_alerts(scored)).collect()]
    assert [json.loads(v)["alert_id"] for v in once] == [json.loads(v)["alert_id"] for v in again]
