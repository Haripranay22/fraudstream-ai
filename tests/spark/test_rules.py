"""2.05: nightly profiles + stateful rules on a real Spark stream (make spark-test)."""

from __future__ import annotations

from datetime import date

import pytest

from streaming.ingest import dedupe, parse, valid
from streaming.profiles import build
from streaming.rules import merchant_alerts, score
from streaming.rules_core import (AMOUNT_5X_NORM, CARD_TEST_FOLLOWUP, CARD_TEST_MERCHANT, CARD_TEST_PROBE,
                                  IMPOSSIBLE_TRAVEL, VEL_5_IN_10M)
from tests.spark.helpers import KAFKA_SCHEMA, FileStream, kafka_row, txn

LA = {"lat": 34.05, "lon": -118.24}


def batch_txns(spark, *ts):
    return valid(parse(spark.createDataFrame([kafka_row(t, key=t["card_id"], offset=i) for i, t in enumerate(ts)],
                                             KAFKA_SCHEMA)))


# ---- profiles -------------------------------------------------------------------

def test_profile_uses_only_earlier_days_and_approved_txns(spark):
    txns = batch_txns(spark,
                      txn("a", "2026-09-01T10:00:00.000Z", amount=10.0),
                      txn("b", "2026-09-01T20:00:00.000Z", amount=30.0),
                      txn("c", "2026-09-02T09:00:00.000Z", amount=1000.0),          # same day as snapshot 09-02: excluded
                      txn("d", "2026-09-02T10:00:00.000Z", amount=500.0, status="declined"))
    cust, pop = build(txns)
    rows = {r["as_of_date"]: r for r in cust.collect()}
    assert date(2026, 9, 1) not in rows                                              # no history yet
    assert rows[date(2026, 9, 2)]["cust_mean"] == 20.0 and rows[date(2026, 9, 2)]["cust_count"] == 2
    assert rows[date(2026, 9, 3)]["cust_mean"] == pytest.approx(1040 / 3)            # declined 500 never counts
    assert {r["as_of_date"]: r["pop_mean"] for r in pop.collect()}[date(2026, 9, 2)] == 20.0


# ---- stateful scoring -----------------------------------------------------------

@pytest.fixture
def profiles(spark):
    """Customer cust_1 spends ~50 at mcc 5411 (10 txns of history); population mean 60."""
    cust = spark.createDataFrame([(date(2026, 9, 10), "cust_1", "5411", 50.0, 10)],
                                 "as_of_date date, customer_id string, mcc string, cust_mean double, cust_count int")
    pop = spark.createDataFrame([(date(2026, 9, 10), "5411", 60.0)], "as_of_date date, mcc string, pop_mean double")
    return cust, pop


def run_stream(spark, tmp_path, df_fn, *batches):
    fs = FileStream(spark, tmp_path)
    name = f"q_{tmp_path.name}".replace("-", "_")
    q = (df_fn(dedupe(valid(parse(fs.stream())))).writeStream.format("memory").queryName(name)
         .outputMode("append").option("checkpointLocation", str(tmp_path / "ckpt")).start())
    try:
        for b in batches:
            fs.push(*b)
            q.processAllAvailable()
        return spark.sql(f"select * from {name}").collect()
    finally:
        q.stop()


def at(minute, second=0):
    return f"2026-09-10T10:{minute:02d}:{second:02d}.000Z"


def test_velocity_and_amount_spike_across_micro_batches(spark, tmp_path, profiles):
    online = dict(channel="online", lat=None, lon=None)
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn(f"v{i}", at(i), **online) for i in range(3)],
                      [txn(f"v{i}", at(i), **online) for i in range(3, 5)]
                      + [txn("big", at(30), amount=300.0, **online)])               # 6x the customer's 50
    got = {r["txn_id"]: r for r in rows}
    assert got["v3"]["reasons"] == [] and got["v4"]["reasons"] == [VEL_5_IN_10M]
    assert got["v4"]["card_txns_10m"] == 5 and got["v4"]["action"] == "step_up"
    assert got["big"]["reasons"] == [AMOUNT_5X_NORM] and got["big"]["amount_ratio"] == pytest.approx(6.0)
    assert got["big"]["baseline_mean"] == 50.0 and got["big"]["action"] == "step_up"
    assert got["v0"]["rules_version"] == "rules-v1" and got["v0"]["action"] == "allow"


def test_impossible_travel_state_survives_between_batches(spark, tmp_path, profiles):
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn("home", at(0))], [txn("far", at(40), **LA)])
    far = next(r for r in rows if r["txn_id"] == "far")
    assert far["reasons"] == [IMPOSSIBLE_TRAVEL] and far["action"] == "decline" and far["travel_kmh"] > 900


def test_card_testing_probe_then_cashout(spark, tmp_path, profiles):
    probe = dict(channel="online", lat=None, lon=None, mcc="8398", merchant_id="m_don")
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn("p1", at(0), amount=1.0, status="declined", **probe),
                       txn("p2", at(1), amount=2.0, **probe), txn("p3", at(2), amount=0.5, **probe)],
                      [txn("cash", at(40), amount=60.0, **probe)])
    got = {r["txn_id"]: r["reasons"] for r in rows}
    assert got == {"p1": [], "p2": [], "p3": [CARD_TEST_PROBE], "cash": [CARD_TEST_FOLLOWUP]}


def test_each_txn_is_scored_once(spark, tmp_path, profiles):
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn("a", at(0)), txn("a", at(0))], [txn("a", at(0)), txn("b", at(1))])
    assert sorted(r["txn_id"] for r in rows) == ["a", "b"]


def test_merchant_alert_from_many_cards(spark, tmp_path):
    probes = [txn(f"p{i}", at(i), card_id=f"card_{i}", amount=1.0, channel="online", lat=None, lon=None,
                  merchant_id="m_bad", status="declined" if i % 3 else "approved") for i in range(10)]
    rows = run_stream(spark, tmp_path, merchant_alerts, probes[:5], probes[5:])
    assert len(rows) == 1
    a = rows[0]
    assert a["merchant_id"] == "m_bad" and a["reason"] == CARD_TEST_MERCHANT and a["distinct_cards"] == 8
    assert a["trigger_txn_id"] == "p7" and len(a["card_ids"]) == 8 and a["action"] == "review"


def test_card_state_expires_after_its_ttl(spark, tmp_path, profiles):
    """A card idle for > 25 h of event time loses its state: its next txn starts fresh (no travel anchor)."""
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn("home", "2026-09-10T10:00:00.000Z")],
                      [txn("other", "2026-09-11T12:00:00.000Z", card_id="card_2")],   # watermark passes home + 25 h
                      [txn("tick", "2026-09-11T12:05:00.000Z", card_id="card_2")],    # next batch: timeout fires
                      [txn("back", "2026-09-11T12:06:00.000Z", **LA)])
    back = next(r for r in rows if r["txn_id"] == "back")
    assert back["travel_gap_s"] is None and back["card_txns_10m"] == 1


def test_baseline_source_is_visible(spark, tmp_path, profiles):
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles),
                      [txn("known", at(0)), txn("cold", at(1), mcc="5732"), txn("other_day", "2026-09-11T10:00:00.000Z")])
    got = {r["txn_id"]: r["baseline_source"] for r in rows}
    assert got == {"known": "customer", "cold": None, "other_day": None}   # no snapshot -> spike rule is silent, visibly


def test_shadow_model_score_matches_offline_prediction(spark, tmp_path, profiles):
    """The stream's model_score = the same featurize() + booster offline (#91, #95): no train/serve skew."""
    import json as _json

    import numpy as np
    import pandas as pd
    import xgboost as xgb

    from ml.features import FEATURES, featurize

    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.random((200, len(FEATURES))), columns=list(FEATURES))
    booster = xgb.train({"objective": "binary:logistic", "max_depth": 2}, xgb.DMatrix(X, label=rng.integers(0, 2, 200)), 5)
    path = str(tmp_path / "m")
    booster.save_model(f"{path}.json")
    _json.dump({"model_version": "test-v0", "best_iteration": 4}, open(f"{path}.meta.json", "w"))

    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles, model_path=path),
                      [txn("a", at(0)), txn("b", at(1), amount=300.0, channel="online", lat=None, lon=None)])
    got = pd.DataFrame([r.asDict() for r in rows]).sort_values("txn_id").reset_index(drop=True)
    offline = booster.predict(xgb.DMatrix(featurize(got), feature_names=list(FEATURES)), iteration_range=(0, 5))
    assert all(v.startswith("test-v0@") for v in got["model_version"])   # version + content hash
    assert np.allclose(got["model_score"].to_numpy(dtype=float), offline, atol=1e-6)
    assert got["action"].tolist() == ["allow", "step_up"]          # the model never changes the action


def test_without_a_model_the_score_is_null(spark, tmp_path, profiles):
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles), [txn("a", at(0))])
    assert rows[0]["model_score"] is None and rows[0]["model_version"] is None


def test_a_broken_shadow_model_never_stops_the_rules(spark, tmp_path, profiles):
    """Shadow mode (#95, #97): a corrupt model file -> null score, the rules still score every txn."""
    path = str(tmp_path / "broken")
    open(f"{path}.json", "w").write("not a model")
    open(f"{path}.meta.json", "w").write('{"model_version": "broken", "best_iteration": 0}')
    rows = run_stream(spark, tmp_path, lambda s: score(s, *profiles, model_path=path), [txn("a", at(0))])
    assert len(rows) == 1 and rows[0]["action"] == "allow"
    assert rows[0]["model_score"] is None and rows[0]["model_version"] is None
