"""2.09-2.10: model thresholds and action mapping (container: needs xgboost)."""

from __future__ import annotations

import numpy as np
import pandas as pd

from evaluation.compare import combine, model_actions
from ml.train import thresholds


def test_tied_scores_are_never_split():
    """2,000 rows with the same score: any cut would take all of them, so the only safe answer is no action."""
    y = np.zeros(2000, dtype=int)
    y[:20] = 1
    th = thresholds(y, np.full(2000, 0.5), np.full(2000, 100.0))
    acted = (np.full(2000, 0.5) >= th["step_up"]).sum()
    assert acted == 0 and th["valid_cost"] == th["valid_no_model_cost"]


def test_a_perfect_score_declines_the_fraud_within_budget():
    n = 1000
    y = np.zeros(n, dtype=int)
    y[:10] = 1
    p = np.where(y == 1, 0.99, np.linspace(0.5, 0.01, n))
    th = thresholds(y, p, np.full(n, 200.0))
    assert ((p >= th["decline"]) & (y == 1)).sum() == 10 and ((p >= th["decline"]) & (y == 0)).sum() <= 10
    assert (p >= th["step_up"]).mean() <= 0.03


def test_model_actions_and_combine():
    acts = model_actions(np.array([0.95, 0.8, 0.1]), {"decline": 0.9, "step_up": 0.7})
    assert acts.tolist() == ["decline", "step_up", "allow"]
    both = combine(pd.Series(["review", "allow", "decline"]), pd.Series(["step_up", "allow", "allow"]))
    assert both.tolist() == ["step_up", "allow", "decline"]
