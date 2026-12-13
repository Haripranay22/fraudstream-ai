"""5.04 'why it fired' lines: built from the alert's own numbers, one per reason code."""

from explainer.evidence import evidence, reasons_of


def test_reasons_parse_from_snowflake_json_text():
    assert reasons_of('["A", "B"]') == ["A", "B"] and reasons_of(None) == [] and reasons_of(["X"]) == ["X"]


def test_each_reason_quotes_its_trigger_value_and_threshold():
    lines = dict(evidence({"reasons": '["IMPOSSIBLE_TRAVEL", "VEL_5_IN_10M", "AMOUNT_5X_NORM"]',
                           "travel_km": 1506.6, "travel_gap_s": 2820, "travel_kmh": 1943.3, "card_txns_10m": 6,
                           "amount": 2412.5, "amount_ratio": 7.4, "baseline_mean": 326.01,
                           "baseline_source": "customer", "mcc": "5732"}))
    assert "1,507 km" in lines["Impossible travel"] and "47 min" in lines["Impossible travel"]
    assert "1,943 km/h" in lines["Impossible travel"] and "900 km/h" in lines["Impossible travel"]
    assert lines["Too many transactions, too fast"].startswith("6 transactions")
    assert "7.4× this customer's usual electronics spend of $326.01" in lines["Unusually large amount"]


def test_merchant_alert_and_same_time_travel():
    (name, line), = evidence({"reasons": ["CARD_TEST_MERCHANT"], "distinct_cards": 11, "decline_share": 0.727})
    assert "11 different cards" in line and "73% declined" in line
    (_, t), = evidence({"reasons": ["IMPOSSIBLE_TRAVEL"], "travel_km": 3900, "travel_gap_s": 0, "travel_kmh": None})
    assert "at the same moment" in t
