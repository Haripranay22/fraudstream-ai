"""2.09 train the XGBoost model on the stream's own features (#91-#93).

Run (after score_stream.py): make spark JOB=ml/train.py
Data: transactions.scored (features as the stream computed them) + fraud.labels, first copy per txn_id (#87).
Split by event-time day (#88): TRAIN 4-21, VALID 22-28 (early stopping + action thresholds), TEST 29-42 untouched
here (2.10 evaluates on it). Labels are instant in this replay (#39); with delays on, a label_time <= end-of-VALID
filter would be needed (NOT implemented: labels are read as-is).
Writes data/models/xgb-v1.json (the booster) + xgb-v1.meta.json (features, thresholds, validation metrics).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

import numpy as np
import pandas as pd
import xgboost as xgb

from evaluation.load import day_index, load_all, spark_session
from evaluation.metrics import (BUDGET_SHARE, COST_FALSE_DECLINE, COST_FALSE_STEP_UP, COST_MISSED_OPS,
                                DECLINE_MIN_PRECISION, STEP_UP_MAX_FP_PER_TP, STEP_UP_STOP_RATE,
                                average_precision)
from ml.features import FEATURES, featurize

MODEL_VERSION = "xgb-v1"
TRAIN_DAYS, VALID_DAYS = (4, 21), (22, 28)
PARAMS = {"objective": "binary:logistic", "eval_metric": "aucpr", "tree_method": "hist", "max_depth": 4,
          "eta": 0.05, "subsample": 0.8, "colsample_bytree": 0.8, "min_child_weight": 5, "seed": 42}


def dataset(scored: pd.DataFrame, labels: pd.DataFrame) -> pd.DataFrame:
    df = scored.merge(labels[["txn_id", "fraud_pattern"]], on="txn_id", how="left")
    df["y"] = df["fraud_pattern"].notna().astype(int)
    df["day"] = day_index(df["event_time"], df["event_time"].min())
    return df


def days(df: pd.DataFrame, lo_hi: tuple[int, int]) -> pd.DataFrame:
    return df[(df["day"] >= lo_hi[0]) & (df["day"] <= lo_hi[1])]


def thresholds(y: np.ndarray, p: np.ndarray, amount: np.ndarray) -> dict[str, float]:
    """Action thresholds on VALID days (#92): the (decline, step_up) pair with the lowest #62 cost
    (missed fraud = amount + $15, false decline $25, false step-up $2; a step-up stops 80% of fraud, #93)
    that meets the #62 limits:
    decline band precision >= 0.5, step-up band FP:TP <= 5, all interventions <= 3% of txns."""
    order = np.argsort(-p)
    ys, ps, amt = y[order], p[order], amount[order]
    n = len(ys)
    tp = np.concatenate([[0], np.cumsum(ys)])                          # tp[k] = fraud in the top k
    fraud_amt = np.concatenate([[0.0], np.cumsum(amt * ys)])
    all_fraud_cost = float((amt * ys).sum() + COST_MISSED_OPS * ys.sum())
    # a cut at k must separate distinct scores: `p >= threshold` takes every row tied with row k-1 (review fix)
    valid = np.concatenate([[True], ps[:-1] > ps[1:], [True]])
    cands = np.flatnonzero(valid[: int(BUDGET_SHARE * n) + 1])
    if len(cands) > 121:
        cands = cands[np.unique(np.linspace(0, len(cands) - 1, 121).astype(int))]
    best = (all_fraud_cost, 0, 0)
    for d in cands:                                                    # top d rows declined
        if d and tp[d] / d < DECLINE_MIN_PRECISION:
            continue
        for s_ in cands[cands >= d]:                                   # rows d..s_-1 stepped up
            band_tp, band_n = tp[s_] - tp[d], s_ - d
            if band_n and (band_tp == 0 or (band_n - band_tp) / band_tp > STEP_UP_MAX_FP_PER_TP):
                continue
            saved_decline = fraud_amt[d] + COST_MISSED_OPS * tp[d]
            saved_step_up = STEP_UP_STOP_RATE * (fraud_amt[s_] - fraud_amt[d] + COST_MISSED_OPS * band_tp)
            caught_cost_saved = saved_decline + saved_step_up
            friction = COST_FALSE_DECLINE * (d - tp[d]) + COST_FALSE_STEP_UP * (band_n - band_tp)
            c = all_fraud_cost - caught_cost_saved + friction
            if c < best[0]:
                best = (c, int(d), int(s_))
    _, d, s_ = best
    t_decline = float(ps[d - 1]) if d else 1.01
    t_step_up = float(ps[s_ - 1]) if s_ > d else t_decline
    return {"decline": t_decline, "step_up": t_step_up, "valid_cost": best[0], "valid_no_model_cost": all_fraud_cost}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/models")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    spark = spark_session("train")
    t = load_all(spark)
    df = dataset(t["scored"], t["labels"])
    train, valid = days(df, TRAIN_DAYS), days(df, VALID_DAYS)
    dtrain = xgb.DMatrix(featurize(train), label=train["y"], feature_names=list(FEATURES))
    dvalid = xgb.DMatrix(featurize(valid), label=valid["y"], feature_names=list(FEATURES))
    params = {**PARAMS, "scale_pos_weight": float((train["y"] == 0).sum() / max(train["y"].sum(), 1))}
    booster = xgb.train(params, dtrain, num_boost_round=1000, evals=[(dvalid, "valid")],
                        early_stopping_rounds=50, verbose_eval=100)

    p_valid = booster.predict(dvalid, iteration_range=(0, booster.best_iteration + 1))
    th = thresholds(valid["y"].to_numpy(), p_valid, valid["amount"].to_numpy(dtype=float))
    booster.save_model(f"{args.out}/{MODEL_VERSION}.json")
    with open(f"{args.out}/{MODEL_VERSION}.json", "rb") as f:
        sha = hashlib.sha256(f.read()).hexdigest()
    gain = booster.get_score(importance_type="gain")
    meta = {"model_version": MODEL_VERSION, "sha256": sha, "features": list(FEATURES), "best_iteration": booster.best_iteration,
            "train_days": TRAIN_DAYS, "valid_days": VALID_DAYS, "thresholds": th, "params": params,
            "valid": {"txns": len(valid), "fraud": int(valid["y"].sum()),
                      "average_precision": average_precision(valid["y"].to_numpy(), p_valid)},
            "gain": dict(sorted(gain.items(), key=lambda kv: -kv[1]))}
    with open(f"{args.out}/{MODEL_VERSION}.meta.json", "w") as f:
        json.dump(meta, f, indent=2)
    print(json.dumps({k: meta[k] for k in ("best_iteration", "thresholds", "valid")}, indent=2))
    print("top gain:", list(meta["gain"].items())[:6])
    spark.stop()


if __name__ == "__main__":
    main()
