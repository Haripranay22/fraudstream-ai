"""The demo page's numbers must agree with each other (they appear in README screenshots)."""

from explainer.demo_data import PERF


def test_demo_totals_match_pattern_rows():
    t, rows = PERF["totals"][0], PERF["patterns"]
    assert sum(r["fraud_txns"] for r in rows) == t["fraud_txns"]
    assert sum(r["fraud_usd"] for r in rows) == t["fraud_usd"]
    assert sum(r["caught"] for r in rows) == t["fraud_caught"]
    assert sum(r["caught_usd"] for r in rows) == t["fraud_caught_usd"]
    assert t["flagged"] - t["good_customers_flagged"] == t["fraud_caught"]
