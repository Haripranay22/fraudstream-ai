"""2.08 metrics in pandas (no Spark): what was caught, at what cost, against the #62 operating spec.

Input `txns`: one row per labeled-or-scored txn with txn_id, card_id, merchant_id, amount (float), event_time,
action, reasons (list), fraud_pattern + attack_id (NaN for legit), day. Missing scores (quarantined / too late)
have action NaN and count as missed (#72). `merchant_alerts`: merchant_id, event_time, card_ids.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

ALLOW, REVIEW, STEP_UP, DECLINE = "allow", "review", "step_up", "decline"

# Operating spec #62
BUDGET_SHARE = 0.03            # all interventions <= 3% of txns
REVIEW_CAPACITY_SHARE = 0.01   # review queue <= 1% of txns
DECLINE_MIN_PRECISION = 0.5    # decline: FP:TP <= 1:1
STEP_UP_MAX_FP_PER_TP = 5.0
COST_MISSED_OPS = 15.0         # missed fraud = amount + $15
COST_FALSE_DECLINE = 25.0
COST_FALSE_STEP_UP = 2.0
COST_REVIEW_CASE = 5.0         # every review case, fraud or not (txn reviews + merchant alerts)
STEP_UP_STOP_RATE = 0.8        # #93 (assumption): a one-time code stops 80% of fraud; 20% get through (SIM swap, phished code)
MERCHANT_WINDOW = pd.Timedelta(minutes=15)   # a merchant alert covers the probes of the 15 min before it (#78)


@dataclass(frozen=True)
class Split:
    name: str
    first_day: int
    last_day: int


TUNE = Split("tune", 4, 28)    # days 1-3 = warm-up, no attacks (#40)
TEST = Split("test", 29, 42)


def caught_by_merchant_alert(txns: pd.DataFrame, merchant_alerts: pd.DataFrame) -> pd.Series:
    """True for a txn whose card is listed in a merchant alert at its merchant, raised at or after it, within 15 min."""
    if merchant_alerts.empty:
        return pd.Series(False, index=txns.index)
    a = merchant_alerts[["merchant_id", "event_time", "card_ids"]].explode("card_ids")
    a = a.rename(columns={"card_ids": "card_id", "event_time": "alert_time"})
    m = txns.rename_axis("index").reset_index()[["index", "txn_id", "merchant_id", "card_id", "event_time"]].merge(a, on=["merchant_id", "card_id"])
    hit = m[(m["alert_time"] >= m["event_time"]) & (m["alert_time"] - m["event_time"] <= MERCHANT_WINDOW)]
    return pd.Series(txns.index.isin(hit["index"]), index=txns.index)


def prepare(txns: pd.DataFrame, merchant_alerts: pd.DataFrame) -> pd.DataFrame:
    df = txns.copy()
    df["fraud"] = df["fraud_pattern"].notna()
    df["action"] = df["action"].fillna("missing")          # quarantined / too late: never scored
    df["intervened"] = df["action"].isin([REVIEW, STEP_UP, DECLINE])
    df["by_merchant_alert"] = caught_by_merchant_alert(df, merchant_alerts)
    df["caught"] = df["intervened"] | df["by_merchant_alert"]
    return df


def in_split(df: pd.DataFrame, split: Split) -> pd.DataFrame:
    return df[(df["day"] >= split.first_day) & (df["day"] <= split.last_day)]


def per_pattern(df: pd.DataFrame) -> pd.DataFrame:
    f = df[df["fraud"]]
    rows = []
    for pattern, g in f.groupby("fraud_pattern"):
        attacks = g.groupby("attack_id")
        first = attacks["event_time"].min()
        first_caught = g[g["caught"]].groupby("attack_id")["event_time"].min()
        ttd = (first_caught - first.loc[first_caught.index]).dt.total_seconds() / 60
        rows.append({"pattern": pattern, "txns": len(g), "txn_recall": g["caught"].mean(),
                     "dollar_recall": g.loc[g["caught"], "amount"].sum() / g["amount"].sum(),
                     "attacks": attacks.ngroups, "attack_recall": len(first_caught) / attacks.ngroups,
                     "median_min_to_catch": float(ttd.median()) if len(ttd) else np.nan})
    return pd.DataFrame(rows).set_index("pattern")


def per_reason(df: pd.DataFrame) -> pd.DataFrame:
    r = df[["reasons", "fraud"]].explode("reasons").dropna(subset=["reasons"])
    if r.empty:
        return pd.DataFrame(columns=["hits", "fraud", "precision"])
    out = r.groupby("reasons")["fraud"].agg(hits="size", fraud="sum")
    out["precision"] = out["fraud"] / out["hits"]
    return out


def per_action(df: pd.DataFrame) -> pd.DataFrame:
    out = df.groupby("action")["fraud"].agg(txns="size", fraud="sum")
    out["precision"] = out["fraud"] / out["txns"]
    # 0 fraud caught: infinite false alarms per fraud (not NaN, which would pass every limit check)
    out["fp_per_tp"] = np.where(out["fraud"] > 0, (out["txns"] - out["fraud"]) / out["fraud"].clip(lower=1), np.inf)
    return out


def cost(df: pd.DataFrame, merchant_alert_count: int, step_up_stop_rate: float = STEP_UP_STOP_RATE) -> dict[str, float]:
    f, legit = df[df["fraud"]], df[~df["fraud"]]
    loss = f["amount"] + COST_MISSED_OPS
    through = (~f["caught"]).astype(float)
    through[f["caught"] & (f["action"] == STEP_UP) & ~f["by_merchant_alert"]] = 1 - step_up_stop_rate
    missed = float((loss * through).sum())
    friction = (COST_FALSE_DECLINE * (legit["action"] == DECLINE).sum()
                + COST_FALSE_STEP_UP * (legit["action"] == STEP_UP).sum())
    review = COST_REVIEW_CASE * ((df["action"] == REVIEW).sum() + merchant_alert_count)
    no_rules = f["amount"].sum() + COST_MISSED_OPS * len(f)
    return {"missed_fraud": missed, "customer_friction": friction, "review_ops": review,
            "total": missed + friction + review, "no_rules_total": no_rules}


def average_precision(y: np.ndarray, p: np.ndarray) -> float:
    """Area under the precision-recall curve (step-wise), for a binary label y and score p."""
    order = np.argsort(-p)
    y = np.asarray(y)[order]
    precision = np.cumsum(y) / np.arange(1, len(y) + 1)
    return float((precision * y).sum() / max(y.sum(), 1))


def summary(df: pd.DataFrame, merchant_alert_count: int, days: int) -> dict[str, float]:
    f = df[df["fraud"]]
    acts = per_action(df)

    def precision(a: str) -> float:
        return float(acts.loc[a, "precision"]) if a in acts.index else np.nan

    def fp_per_tp(a: str) -> float:
        return float(acts.loc[a, "fp_per_tp"]) if a in acts.index else np.nan

    reviews = (df["action"] == REVIEW).sum() + merchant_alert_count
    c = cost(df, merchant_alert_count)
    out = {"txns": len(df), "fraud_txns": len(f), "intervention_rate": df["intervened"].mean(),
           "txn_recall": f["caught"].mean(), "dollar_recall": f.loc[f["caught"], "amount"].sum() / f["amount"].sum(),
           "decline_precision": precision(DECLINE), "step_up_fp_per_tp": fp_per_tp(STEP_UP),
           "review_cases_per_day": reviews / days, "review_share": reviews / len(df),
           "cost_total": c["total"], "cost_no_rules": c["no_rules_total"], "cost_saved_share": 1 - c["total"] / c["no_rules_total"]}
    out["meets_spec"] = bool(out["intervention_rate"] <= BUDGET_SHARE and out["review_share"] <= REVIEW_CAPACITY_SHARE
                             and not (out["decline_precision"] < DECLINE_MIN_PRECISION)
                             and not (out["step_up_fp_per_tp"] > STEP_UP_MAX_FP_PER_TP))
    return out
