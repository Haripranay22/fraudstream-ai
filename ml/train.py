"""Train XGBoost on the #76 features + rule codes; compare 'rules + model' with the rules (#74-#79).

Run: `python -m ml.train` (or `make train`). `--rebuild` recomputes the cached tables.

Split (#74): seed 42 by time: train days 4-10, validation 11-12 (early stopping, threshold),
test 13-14; plus all of seed 7 (days 4-14) as a larger held-out test of unseen customers.
Labels with no delay (#75): optimistic, see PROGRESS.md.

Writes data/ml/ (gitignored): the cached tables, the model, and its thresholds. Prints, per
split: share alerted, precision (overall, high / medium tier), recall, dollar recall, and
recall per pattern, for the rules alone and for rules + model (two tiers + spike guardrail).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import average_precision_score

from ml.dataset import X, build
from ml.policy import decide, fit_thresholds
from ml.sources import from_generator
from streaming.schemas import PATTERNS

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "ml"
MODEL = OUT / "model-v1.json"
TRAIN_DAYS, VALID_DAYS, TEST_DAYS = range(4, 11), range(11, 13), range(13, 15)
SEED_MAIN, SEED_HELDOUT = 42, 7
PARAMS = dict(n_estimators=2000, learning_rate=0.05, max_depth=6, subsample=0.8, colsample_bytree=0.8,
              min_child_weight=1, tree_method="hist", enable_categorical=True, eval_metric="aucpr",
              early_stopping_rounds=100, random_state=0, n_jobs=-1)


# A cached table is only valid for the code + config that built it: the key hashes them.
TABLE_INPUTS = ("streaming/features.py", "streaming/rules.py", "streaming/schemas.py",
                "streaming/settings.py", "ml/dataset.py", "ml/sources.py", "generator/*.py",
                "generator/config.yaml")


def table_key() -> str:
    h = hashlib.sha256()
    for pattern in TABLE_INPUTS:
        for f in sorted(ROOT.glob(pattern)):
            h.update(f.relative_to(ROOT).as_posix().encode() + b"\0" + f.read_bytes())
    return h.hexdigest()[:12]


def table(seed: int, rebuild: bool) -> pd.DataFrame:
    path = OUT / f"table-seed{seed}-{table_key()}.pkl"
    if path.exists() and not rebuild:
        return pd.read_pickle(path)
    raw, labels = from_generator(seed)
    df = build(raw, labels)
    OUT.mkdir(parents=True, exist_ok=True)
    df.to_pickle(path)
    return df


def line(name: str, df: pd.DataFrame, sev: np.ndarray) -> str:
    y = df["fraud"].to_numpy() == 1
    alert, high, med = sev != None, sev == "high", sev == "medium"   # noqa: E711 (object array)
    amt = df["amount"].to_numpy()
    prec = lambda m: f"{(m & y).sum() / m.sum():.2f}" if m.any() else "  -"
    share = lambda part, whole: part / whole if whole else float("nan")
    per = " ".join(f"{alert[(df['pattern'] == p).to_numpy()].mean():.2f}" for p in PATTERNS)
    return (f"  {name:<17} {alert.mean():>6.2%} {prec(alert):>5} ({prec(high)} / {prec(med)})"
            f" {share((alert & y).sum(), y.sum()):>6.2f} {share(amt[alert & y].sum(), amt[y].sum()):>6.2f}"
            f"   {per}")


def report(name: str, df: pd.DataFrame, score: np.ndarray, high: float, medium: float) -> None:
    """'rules alone', 'rules + model' (the #77/#79 policy), and the model's top N at the rules'
    alert count N: an equal-volume check that the gain is more than just more alerts."""
    rules_sev = df["severity"].to_numpy(dtype=object)
    final = decide(score, df["rule_codes"].tolist(), high, medium)
    y = df["fraud"].to_numpy()
    auc = average_precision_score(y, score) if y.any() else float("nan")
    print(f"\n== {name}: {len(df):,} txns, {int(y.sum()):,} fraud | PR-AUC {auc:.3f}")
    print(f"  {'':<17} {'alerted':>7} {'prec (high / med)':>18} {'recall':>6} {'$ rec':>6}   "
          f"{' '.join(p[:5] for p in PATTERNS)}")
    print(line("rules alone", df, rules_sev))
    print(line("rules + model", df, final))
    n = int((rules_sev != None).sum())                                # noqa: E711
    top = np.zeros(len(df), dtype=bool)
    top[np.argsort(-score, kind="stable")[:n]] = True
    print(line("model, rules' vol", df, np.where(top, "high", None).astype(object)))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--rebuild", action="store_true", help="recompute the cached feature tables")
    args = ap.parse_args(argv)
    main_df, held = table(SEED_MAIN, args.rebuild), table(SEED_HELDOUT, args.rebuild)
    train = main_df[main_df["day"].isin(TRAIN_DAYS)]
    valid = main_df[main_df["day"].isin(VALID_DAYS)]
    test = main_df[main_df["day"].isin(TEST_DAYS)]
    held = held[held["day"] >= TRAIN_DAYS.start]
    print(f"train {len(train):,} ({train['fraud'].sum():,} fraud) | valid {len(valid):,} "
          f"({valid['fraud'].sum():,}) | test {len(test):,} ({test['fraud'].sum():,}) | "
          f"seed {SEED_HELDOUT} {len(held):,} ({held['fraud'].sum():,})")

    mccs = sorted(train["mcc"].astype(str).unique())      # one fixed category list for every table
    model = xgb.XGBClassifier(**PARAMS)
    model.fit(X(train, mccs), train["fraud"], eval_set=[(X(valid, mccs), valid["fraud"])], verbose=False)
    print(f"trees: {model.best_iteration + 1} (early stopping on validation PR-AUC)")
    OUT.mkdir(parents=True, exist_ok=True)
    model.save_model(MODEL)

    high, medium = fit_thresholds(valid["fraud"].to_numpy(), model.predict_proba(X(valid, mccs))[:, 1])
    print(f"thresholds (fitted on validation): high >= {high:.3f}, medium >= {medium:.3f}, "
          f"+ AMOUNT_SPIKE -> at least medium")
    for name, df in (("validation (days 11-12, thresholds fitted here)", valid), ("test (days 13-14)", test),
                     (f"seed {SEED_HELDOUT} (days 4-14)", held)):
        report(name, df, model.predict_proba(X(df, mccs))[:, 1], high, medium)

    gain = model.get_booster().get_score(importance_type="gain")
    total = sum(gain.values())
    print("\nfeature importance (share of gain):")
    for f, g in sorted(gain.items(), key=lambda kv: -kv[1]):
        print(f"  {f:<26} {g / total:.3f}")
    (OUT / "model-v1-meta.json").write_text(json.dumps(
        {"inputs": list(X(train, mccs).columns), "mcc_categories": mccs, "params": PARAMS,
         "best_iteration": model.best_iteration, "threshold_high": high, "threshold_medium": medium,
         "table_key": table_key()}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
