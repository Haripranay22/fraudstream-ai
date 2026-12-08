"""From model score + rule codes to an alert severity (#77, #79).

Thresholds are fitted on validation only:
- high: the lowest score whose alerts (everything at or above it) are >= HIGH_PRECISION precise;
- medium: below high, down to where the band [medium, high) is still >= BAND_PRECISION precise.
A threshold only sits where the score drops, so tied scores are all in or all out.
Then the guardrail: AMOUNT_SPIKE raises a txn to at least medium (#79).
"""

from __future__ import annotations

import numpy as np

from streaming import rules

HIGH_PRECISION = 0.95
BAND_PRECISION = 0.50
GUARDRAIL_MEDIUM = (rules.AMOUNT_SPIKE,)


def fit_thresholds(y: np.ndarray, score: np.ndarray) -> tuple[float, float]:
    """(high, medium) from validation labels and scores."""
    order = np.argsort(-score, kind="stable")
    ys, ss = np.asarray(y)[order], np.asarray(score)[order]
    n = len(ys)
    ends = np.append(ss[1:] < ss[:-1], True)          # last row of each run of equal scores
    precision = np.cumsum(ys) / np.arange(1, n + 1)
    ok = np.flatnonzero((precision >= HIGH_PRECISION) & ends)
    if not len(ok):
        raise ValueError(f"no score reaches {HIGH_PRECISION} precision on validation")
    k = ok.max()
    band = np.cumsum(ys[k + 1:]) / np.arange(1, n - k)
    ok_band = np.flatnonzero((band >= BAND_PRECISION) & ends[k + 1:])
    medium = ss[k + 1 + ok_band.max()] if len(ok_band) else ss[k]   # no band: medium == high
    return float(ss[k]), float(medium)


def decide(score: np.ndarray, rule_codes: list[str], high: float, medium: float) -> np.ndarray:
    """Severity per txn: 'high' | 'medium' | None. `rule_codes`: comma-joined codes per txn."""
    out = np.where(score >= high, "high", np.where(score >= medium, "medium", None)).astype(object)
    for i, codes in enumerate(rule_codes):
        if out[i] is None and any(c in codes.split(",") for c in GUARDRAIL_MEDIUM):
            out[i] = "medium"
    return out
