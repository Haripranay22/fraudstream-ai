"""ml/policy.py: two tiers fitted on validation + the AMOUNT_SPIKE guardrail (#77, #79)."""

import numpy as np
import pytest

pytest.importorskip("pandas")

from ml.policy import decide, fit_thresholds  # noqa: E402


def test_high_is_the_lowest_score_with_95_percent_precision():
    # scores descend: 20 fraud, 1 legit, 3 fraud -> top 24 at 23/24 = 0.958 (25 would be 0.92);
    # then 0, 1 -> band of 2 at 0.50 (3 would be 0.33); then legit only
    y = np.array([1] * 20 + [0] + [1] * 2 + [1, 0, 1, 0] + [0] * 10)
    s = np.linspace(1, 0, len(y))
    high, medium = fit_thresholds(y, s)
    top = s >= high
    assert y[top].mean() >= 0.95 and top.sum() == 24           # 23 / 24 = 0.958
    band = (s >= medium) & (s < high)
    assert y[band].mean() >= 0.5 and band.sum() == 2


def test_no_score_good_enough_is_an_error():
    with pytest.raises(ValueError):
        fit_thresholds(np.array([0, 1, 0, 1]), np.array([0.9, 0.8, 0.7, 0.6]))


def test_decide_tiers_and_spike_guardrail():
    s = np.array([0.99, 0.5, 0.1, 0.1, 0.99])
    codes = ["", "", "AMOUNT_SPIKE", "VELOCITY_BURST", "AMOUNT_SPIKE"]
    assert decide(s, codes, high=0.9, medium=0.4).tolist() == ["high", "medium", "medium", None, "high"]


def test_tied_scores_are_all_in_or_all_out():
    # 10 fraud at 1.0, then a tie at 0.5 of 1 fraud + 3 legit. Cutting inside the tie would claim
    # 11/11 precision but `score >= 0.5` alerts all 14 (0.79). High must stop above the tie.
    y = np.array([1] * 10 + [1, 0, 0, 0])
    s = np.array([1.0] * 10 + [0.5] * 4)
    high, medium = fit_thresholds(y, s)
    assert high == 1.0
    assert medium == high                     # the tie is 0.25 precise: no medium band


def test_thresholds_are_inclusive():
    assert decide(np.array([0.9, 0.4]), ["", ""], high=0.9, medium=0.4).tolist() == ["high", "medium"]
