"""2.10 rules vs XGBoost vs both, on held-out TEST days (#94).

Run (after ml/train.py): make spark JOB=evaluation/compare.py   -> reports/rules_vs_model.md
"model" = XGBoost score -> action by the thresholds chosen on VALID days (#92). "rules + model" = the stronger
action of the two per txn, plus the rules' merchant alerts. If transactions.scored carries the stream's own
shadow score (model_score, #95), it is checked against the offline prediction (train/serve skew).
"""

from __future__ import annotations

import argparse
import json

import numpy as np
import pandas as pd
import xgboost as xgb

from evaluation.load import eval_frame, load_all, spark_session
from evaluation.metrics import TEST, per_pattern, prepare, summary
from evaluation.rules_eval import evaluate, md_table, split_view
from ml.features import FEATURES, featurize
from ml.train import average_precision
from streaming.rules_core import ACTION_RANK, ALLOW, DECLINE, STEP_UP

MODEL_REASON = "MODEL_SCORE"


def model_actions(p: np.ndarray, th: dict) -> np.ndarray:
    return np.where(p >= th["decline"], DECLINE, np.where(p >= th["step_up"], STEP_UP, ALLOW))


def combine(rule_action: pd.Series, model_action: pd.Series) -> pd.Series:
    return pd.Series(np.where(rule_action.map(ACTION_RANK) >= model_action.map(ACTION_RANK), rule_action, model_action),
                     index=rule_action.index)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="data/models/xgb-v1")
    ap.add_argument("--out", default="reports/rules_vs_model.md")
    args = ap.parse_args()

    meta = json.load(open(f"{args.model}.meta.json"))
    booster = xgb.Booster()
    booster.load_model(f"{args.model}.json")

    spark = spark_session("compare")
    t = load_all(spark)
    start = t["raw"]["event_time"].min()
    scored = t["scored"].copy()
    p = booster.predict(xgb.DMatrix(featurize(scored), feature_names=list(FEATURES)),
                        iteration_range=(0, meta["best_iteration"] + 1))
    scored["p"] = p
    scored["model_action"] = model_actions(p, meta["thresholds"])

    skew = None
    if "model_score" in scored and scored["model_score"].notna().any():
        s = scored.dropna(subset=["model_score"])
        skew = float(np.abs(s["model_score"].astype(float) - s["p"]).max())

    merchant = t["alerts"][t["alerts"]["alert_type"] == "merchant"][["merchant_id", "event_time", "card_ids"]]
    none = merchant.iloc[0:0]
    systems = {}
    rules = scored[["txn_id", "action", "reasons"]]
    model = scored.assign(action=scored["model_action"],
                          reasons=[[MODEL_REASON] if a != ALLOW else [] for a in scored["model_action"]])
    both = scored.assign(action=combine(scored["action"], scored["model_action"]),
                         reasons=[r + ([MODEL_REASON] if a != ALLOW else []) for r, a in zip(scored["reasons"], scored["model_action"])])
    for name, decisions, alerts in (("rules v1", rules, merchant), ("model", model, none), ("rules + model", both, merchant)):
        prepared, mal = evaluate(eval_frame(t["raw"], decisions, t["labels"]), alerts, start)
        d, n_alerts, n_days = split_view(prepared, mal, TEST)
        systems[name] = (summary(d, n_alerts, n_days), per_pattern(d))

    test_rows = eval_frame(t["raw"], scored[["txn_id", "action", "reasons"]], t["labels"])
    test_rows = test_rows[(test_rows["day"] >= TEST.first_day) & (test_rows["day"] <= TEST.last_day)]
    test_p = test_rows[["txn_id"]].merge(scored[["txn_id", "p"]], on="txn_id", how="left")["p"].fillna(0).to_numpy()
    ap_test = average_precision(test_rows["fraud_pattern"].notna().to_numpy().astype(int), test_p)

    show = ["intervention_rate", "txn_recall", "dollar_recall", "decline_precision", "step_up_fp_per_tp",
            "review_cases_per_day", "cost_total", "cost_saved_share", "meets_spec"]
    head = pd.DataFrame({n: {k: s[k] for k in show} for n, (s, _) in systems.items()})
    recall = pd.DataFrame({n: pp["dollar_recall"] for n, (_, pp) in systems.items()})
    attack = pd.DataFrame({n: pp["attack_recall"] for n, (_, pp) in systems.items()})
    gain = pd.DataFrame({"gain": meta["gain"]}).head(10)

    report = ["# Rules vs XGBoost (2.10)", "",
              f"Held-out TEST days {TEST.first_day}-{TEST.last_day}. Model `{meta['model_version']}` trained on days "
              f"{meta['train_days'][0]}-{meta['train_days'][1]}, thresholds on days {meta['valid_days'][0]}-{meta['valid_days'][1]} "
              f"(decline >= {meta['thresholds']['decline']:.3f}, step-up >= {meta['thresholds']['step_up']:.3f}, #92). "
              "Costs: #62 + step-up stops 80% of fraud (#93). Synthetic data: the model learns this generator's patterns.", "",
              f"Average precision on TEST: **{ap_test:.3f}** (VALID: {meta['valid']['average_precision']:.3f}).",
              "" if skew is None else f"Stream shadow score vs offline prediction: max |difference| = {skew:.2e} (train/serve skew check).", "",
              "## Headline", "", md_table(head, "metric"), "",
              "## Dollar recall per pattern", "", md_table(recall, "pattern"), "",
              "## Attack recall per pattern", "", md_table(attack, "pattern"), "",
              "## What the model uses (gain, top 10)", "", md_table(gain, "feature"), ""]
    with open(args.out, "w") as f:
        f.write("\n".join(report) + "\n")
    print("\n".join(report))
    spark.stop()


if __name__ == "__main__":
    main()
