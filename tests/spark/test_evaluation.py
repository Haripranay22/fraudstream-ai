"""2.08 evaluation metrics (pandas; runs in the Spark container where pandas is installed)."""

from __future__ import annotations

import pandas as pd
import pytest

from evaluation.metrics import TEST, caught_by_merchant_alert, cost, in_split, per_pattern, prepare, summary

T0 = pd.Timestamp("2026-09-30 10:00")


def frame(rows):
    df = pd.DataFrame(rows, columns=["txn_id", "card_id", "merchant_id", "amount", "event_time", "action",
                                     "reasons", "fraud_pattern", "attack_id", "day"])
    return df


def row(txn_id, action="allow", amount=10.0, minutes=0, pattern=None, attack=None, card="c1", merchant="m1", day=30):
    return (txn_id, card, merchant, amount, T0 + pd.Timedelta(minutes=minutes), action,
            [] if action in ("allow", None) else ["X"], pattern, attack, day)


def test_unscored_fraud_counts_as_missed():
    df = prepare(frame([row("a", None, 100.0, pattern="amount_spike", attack="A")]), pd.DataFrame())
    assert df.loc[0, "action"] == "missing" and not df.loc[0, "caught"]
    assert cost(df, 0)["missed_fraud"] == 115.0                     # amount + $15 (#62)


def test_merchant_alert_catches_listed_cards_within_15_min_after():
    txns = frame([row("p1", card="c1"), row("p2", card="c2", minutes=-20), row("p3", card="c3", minutes=5)])
    alerts = pd.DataFrame({"merchant_id": ["m1"], "event_time": [T0 + pd.Timedelta(minutes=2)],
                           "card_ids": [["c1", "c2", "c3"]]})
    assert caught_by_merchant_alert(txns, alerts).tolist() == [True, False, False]   # too early / after the alert


def test_costs_follow_the_spec():
    df = prepare(frame([row("f1", "decline", 500.0, pattern="velocity_burst", attack="V"),
                        row("l1", "decline"), row("l2", "step_up"), row("l3", "review"),
                        row("f2", "allow", 40.0, pattern="velocity_burst", attack="V")]), pd.DataFrame())
    c = cost(df, merchant_alert_count=2)
    assert c["missed_fraud"] == 55.0 and c["customer_friction"] == 27.0 and c["review_ops"] == 15.0
    assert c["no_rules_total"] == 540.0 + 30.0


def test_attack_recall_and_time_to_catch():
    df = prepare(frame([row("v1", minutes=0, pattern="velocity_burst", attack="V"),
                        row("v2", "step_up", minutes=4, pattern="velocity_burst", attack="V"),
                        row("w1", minutes=0, pattern="velocity_burst", attack="W")]), pd.DataFrame())
    p = per_pattern(df).loc["velocity_burst"]
    assert p["attacks"] == 2 and p["attack_recall"] == 0.5 and p["median_min_to_catch"] == 4.0
    assert p["txn_recall"] == pytest.approx(1 / 3)


def test_spec_check_flags_a_low_precision_decline():
    rows = [row(f"l{i}", "decline") for i in range(3)] + [row("f", "decline", pattern="amount_spike", attack="A")]
    rows += [row(f"ok{i}") for i in range(200)]
    s = summary(prepare(frame(rows), pd.DataFrame()), 0, 1)
    assert s["decline_precision"] == 0.25 and not s["meets_spec"]


def test_split_bounds():
    df = frame([row("a", day=28), row("b", day=29), row("c", day=42), row("d", day=43)])
    assert in_split(df, TEST)["txn_id"].tolist() == ["b", "c"]


def test_a_step_up_lets_20_percent_of_the_loss_through():
    df = prepare(frame([row("f", "step_up", 85.0, pattern="velocity_burst", attack="V")]), pd.DataFrame())
    assert cost(df, 0)["missed_fraud"] == pytest.approx(0.2 * 100.0)   # (85 + 15) x 20% (#93)


def test_a_step_up_band_with_no_fraud_fails_the_spec():
    rows = [row(f"l{i}", "step_up") for i in range(3)] + [row(f"ok{i}") for i in range(200)]
    s = summary(prepare(frame(rows), pd.DataFrame()), 0, 1)
    assert s["step_up_fp_per_tp"] == float("inf") and not s["meets_spec"]


def test_average_precision():
    import numpy as np

    from evaluation.metrics import average_precision
    assert average_precision(np.array([1, 0, 1]), np.array([0.9, 0.8, 0.1])) == pytest.approx((1 + 2 / 3) / 2)
