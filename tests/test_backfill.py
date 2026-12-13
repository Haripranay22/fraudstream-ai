"""3.05 backfill: which raw messages qualify, and the shape of what it publishes (no Kafka)."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

pytest.importorskip("pandas")

from batch.backfill import BACKFILL_VERSION, alert_record, scored_records, valid_txns  # noqa: E402
from streaming.schemas import ALERT_FIELDS, SCORED_FIELDS  # noqa: E402


def raw(txn_id="t1", key="c1", **over):
    v = {"txn_id": txn_id, "card_id": "c1", "customer_id": "u1", "merchant_id": "m1", "mcc": "5411",
         "amount": 12.5, "currency": "USD", "channel": "in_store", "lat": 40.7, "lon": -74.0,
         "status": "approved", "event_time": "2026-09-10T10:00:00.000Z"}
    v.update(over)
    return (0, key, v, 1_800_000_000_000)


def test_valid_txns_applies_ingest_rules_and_first_copy_wins():
    msgs = [raw("a"), raw("a", amount=99.0), raw("b", key="other"), raw("c", channel="atm"),
            raw("d", amount=0), raw("e", lat=None), raw("f", event_time="bad"), (0, "c1", None, 0),
            raw("g", channel="online", lat=None, lon=None)]
    df = valid_txns(msgs)
    assert sorted(df["txn_id"]) == ["a", "g"] and df.loc[df["txn_id"] == "a", "amount"].item() == 12.5


def test_published_records_have_the_exact_contracts():
    txns = valid_txns([raw("a")])
    decisions = pd.DataFrame([{"txn_id": "a", "action": "decline", "reasons": ["IMPOSSIBLE_TRAVEL"],
                               "baseline_source": None, "baseline_mean": None, "amount_ratio": None,
                               "card_txns_10m": 1, "card_probes_10m": 0, "card_probe_declines_10m": 0,
                               "travel_km": 1500.0, "travel_gap_s": 600.0, "travel_kmh": 9000.0}])
    rec = scored_records(txns, decisions, datetime(2026, 12, 13, tzinfo=timezone.utc))[0]
    assert tuple(rec) == SCORED_FIELDS and rec["rules_version"] == BACKFILL_VERSION
    assert rec["event_time"] == "2026-09-10T10:00:00.000Z" and rec["model_score"] is None
    a = alert_record(rec)
    assert tuple(a) == ALERT_FIELDS and a["alert_id"] == "txn:a" and a["entity_id"] == "c1"
