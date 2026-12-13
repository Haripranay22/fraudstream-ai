"""Sample data for `make app-demo`: the page without Snowflake (screenshots, offline demos). Synthetic."""

from __future__ import annotations

ALERTS = [
    {"alert_id": "txn:48e430af-d42f-484c-acdf-e7c493b291df", "alert_type": "txn", "action": "decline",
     "reasons": '["IMPOSSIBLE_TRAVEL"]', "event_time": "2026-10-12 01:09:45", "amount": 3.22, "entity_id": "card_0000017"},
    {"alert_id": "txn:2c15bd03-8074-4e52-be33-c6468f2bf041", "alert_type": "txn", "action": "step_up",
     "reasons": '["VEL_5_IN_10M"]', "event_time": "2026-10-12 00:58:10", "amount": 16.33, "entity_id": "card_0000412"},
    {"alert_id": "txn:943e9bb5-b548-4d5a-acd8-df7e8b3bcda9", "alert_type": "txn", "action": "review",
     "reasons": '["AMOUNT_5X_NORM"]', "event_time": "2026-10-12 00:41:02", "amount": 2412.50, "entity_id": "card_0001190"},
    {"alert_id": "txn:52984dd0-90c2-4258-a60d-0895c622a2be", "alert_type": "txn", "action": "decline",
     "reasons": '["CARD_TEST_PROBE"]', "event_time": "2026-10-12 00:33:19", "amount": 1.50, "entity_id": "card_0002201"},
    {"alert_id": "merchant:merch_00082:99cc5e92-02c1-4250-b1aa-1c0d6a33f0e1", "alert_type": "merchant", "action": "review",
     "reasons": '["CARD_TEST_MERCHANT"]', "event_time": "2026-10-12 00:20:44", "amount": None, "entity_id": "merch_00082"},
]

DETAIL = {
    ALERTS[0]["alert_id"]: {"action": "decline", "reasons": '["IMPOSSIBLE_TRAVEL"]', "amount": 3.22, "mcc": "4111",
                            "merchant_id": "merch_00163", "card_id": "card_0000017", "customer_id": "cust_000008",
                            "channel": "in_store", "status": "approved", "event_time": "2026-10-12 01:09:45",
                            "travel_km": 1506.63, "travel_gap_s": 2791.1, "travel_kmh": 1943.27, "card_txns_10m": 1,
                            "model_score": 0.9547},
    ALERTS[1]["alert_id"]: {"action": "step_up", "reasons": '["VEL_5_IN_10M"]', "amount": 16.33, "mcc": "5815",
                            "merchant_id": "merch_00009", "card_id": "card_0000412", "customer_id": "cust_000201",
                            "channel": "online", "status": "approved", "event_time": "2026-10-12 00:58:10",
                            "card_txns_10m": 6, "amount_ratio": 1.23, "baseline_mean": 13.28,
                            "baseline_source": "customer", "model_score": 0.8121},
    ALERTS[2]["alert_id"]: {"action": "review", "reasons": '["AMOUNT_5X_NORM"]', "amount": 2412.50, "mcc": "5732",
                            "merchant_id": "merch_00140", "card_id": "card_0001190", "customer_id": "cust_000590",
                            "channel": "in_store", "status": "approved", "event_time": "2026-10-12 00:41:02",
                            "amount_ratio": 7.4, "baseline_mean": 326.01, "baseline_source": "customer",
                            "card_txns_10m": 1, "model_score": 0.9312},
    ALERTS[3]["alert_id"]: {"action": "decline", "reasons": '["CARD_TEST_PROBE"]', "amount": 1.50, "mcc": "8398",
                            "merchant_id": "merch_00031", "card_id": "card_0002201", "customer_id": "cust_000955",
                            "channel": "online", "status": "approved", "event_time": "2026-10-12 00:33:19",
                            "card_probes_10m": 4, "card_probe_declines_10m": 2, "card_txns_10m": 4, "model_score": 0.9901},
    ALERTS[4]["alert_id"]: {"action": "review", "reasons": '["CARD_TEST_MERCHANT"]', "merchant_id": "merch_00082",
                            "event_time": "2026-10-12 00:20:44", "distinct_cards": 11, "decline_share": 0.727},
}

RECENT = [{"event_time": f"2026-10-12 0{h}:{m:02d}:00", "amount": a, "merchant_id": mid, "mcc": mcc,
           "channel": ch, "status": st, "action": act}
          for h, m, a, mid, mcc, ch, st, act in [
              (1, 9, 3.22, "merch_00163", "4111", "in_store", "approved", "decline"),
              (0, 22, 42.10, "merch_00011", "5411", "in_store", "approved", "allow"),
              (0, 5, 18.75, "merch_00102", "5812", "in_store", "approved", "allow")]]


def runner(name: str, params: dict) -> list[dict]:
    if name == "alert_detail":
        d = DETAIL.get(params["alert_id"])
        return [d] if d else []
    if name == "card_recent_txns":
        return RECENT
    return []
