"""The demo page's numbers must agree with each other (they appear in README screenshots)."""

from explainer.demo_data import PERF


def test_demo_totals_match_pattern_rows():
    t, rows = PERF["totals"][0], PERF["patterns"]
    assert sum(r["fraud_txns"] for r in rows) == t["fraud_txns"]
    assert sum(r["fraud_usd"] for r in rows) == t["fraud_usd"]
    assert sum(r["caught"] for r in rows) == t["fraud_caught"]
    assert sum(r["caught_usd"] for r in rows) == t["fraud_caught_usd"]
    assert t["flagged"] - t["good_customers_flagged"] == t["fraud_caught"]


def test_every_demo_explanation_passes_the_real_number_check():
    from explainer.demo_data import ALERTS, runner
    from explainer.demo_llm import ScriptedClient
    from explainer.explain import explain
    for a in ALERTS:
        out = explain(a["alert_id"], runner, ScriptedClient())
        assert out.status == "ok", (a["alert_id"], out.unbacked_numbers, out.reliability_claims)
