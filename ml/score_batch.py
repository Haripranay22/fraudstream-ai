"""Batch shadow scoring (#113): score every transaction in Snowflake with the trained model -> RAW.MODEL_SCORES.

Run: make model-scores    (after `make spark JOB=ml/train.py`; Airflow runs it daily before dbt)
Why: the stream only scores what it sees while a model is loaded. Transactions scored before the model existed
(or by the backfill, #104) get their shadow score here, from the same features (fct_transactions) and the same
featurize() as training and the stream (#91). Only txns without a score for this model version are scored.
No model file -> prints a note and exits 0 (the pipeline must not fail because the shadow model is missing).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv

from ml.features import FEATURES, featurize

load_dotenv()   # DB is read at import: without this, a SNOWFLAKE_DATABASE set only in .env would be ignored
DB = os.environ.get("SNOWFLAKE_DATABASE", "FRAUDSTREAM")
COLS = ["txn_id", "amount", "amount_ratio", "card_txns_10m", "card_probes_10m", "card_probe_declines_10m",
        "travel_km", "travel_gap_s", "travel_kmh", "baseline_source", "channel", "status", "mcc"]


def model_version(path: str) -> tuple[str, dict]:
    with open(f"{path}.meta.json") as f:
        meta = json.load(f)
    with open(f"{path}.json", "rb") as f:
        sha = hashlib.sha256(f.read()).hexdigest()
    return f"{meta['model_version']}@{sha[:8]}", meta     # same version string as the stream's ShadowModel (#97)


def score(df: pd.DataFrame, booster, best_iteration: int) -> pd.Series:
    import xgboost as xgb
    dm = xgb.DMatrix(featurize(df), feature_names=list(FEATURES))
    return pd.Series(booster.predict(dm, iteration_range=(0, best_iteration + 1)), index=df.index)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default="data/models/xgb-v1")
    args = ap.parse_args()
    if not os.path.exists(f"{args.model}.json"):
        print(f"no model at {args.model}.json: skipping shadow scores (train with `make spark JOB=ml/train.py`)")
        return 0

    import xgboost as xgb
    from snowflake.connector.pandas_tools import write_pandas

    from loader.kafka_to_snowflake import connect, ensure_raw

    version, meta = model_version(args.model)
    booster = xgb.Booster()
    booster.load_model(f"{args.model}.json")

    con = connect()
    try:
        cur = con.cursor()
        ensure_raw(cur)
        cur.execute(f"""SELECT {', '.join(COLS)} FROM {DB}.MARTS.FCT_TRANSACTIONS f
                        WHERE f.is_scored AND NOT EXISTS (SELECT 1 FROM {DB}.RAW.MODEL_SCORES m
                                                          WHERE m.txn_id = f.txn_id AND m.model_version = %s)""",
                    (version,))
        df = pd.DataFrame(cur.fetchall(), columns=COLS)
        if df.empty:
            print(f"all scored transactions already have a {version} score")
            return 0
        out = pd.DataFrame({"TXN_ID": df["txn_id"], "MODEL_SCORE": score(df, booster, meta["best_iteration"]),
                            "MODEL_VERSION": version,
                            "SCORED_AT": datetime.now(timezone.utc).replace(tzinfo=None)})
        ok, _, rows, _ = write_pandas(con, out, "MODEL_SCORES", database=DB, schema="RAW", use_logical_type=True)
        print(f"{'wrote' if ok else 'FAILED writing'} {rows:,} shadow scores ({version}) to RAW.MODEL_SCORES")
        return 0 if ok else 1
    finally:
        con.close()


if __name__ == "__main__":
    sys.exit(main())
