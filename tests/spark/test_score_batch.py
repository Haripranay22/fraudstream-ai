"""#113: batch shadow scores = the stream's scores (same featurize + booster + version string)."""

import json

import numpy as np
import pandas as pd
import xgboost as xgb

from ml.features import FEATURES, featurize
from ml.score_batch import COLS, model_version, score


def test_batch_score_matches_direct_prediction_and_version_has_hash(tmp_path):
    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.random((100, len(FEATURES))), columns=list(FEATURES))
    booster = xgb.train({"objective": "binary:logistic", "max_depth": 2}, xgb.DMatrix(X, label=rng.integers(0, 2, 100)), 4)
    path = str(tmp_path / "m")
    booster.save_model(f"{path}.json")
    json.dump({"model_version": "xgb-test", "best_iteration": 3}, open(f"{path}.meta.json", "w"))
    version, meta = model_version(path)
    assert version.startswith("xgb-test@") and len(version.split("@")[1]) == 8
    rows = pd.DataFrame([{"txn_id": "a", "amount": 50.0, "amount_ratio": 1.2, "card_txns_10m": 2, "card_probes_10m": 0,
                          "card_probe_declines_10m": 0, "travel_km": None, "travel_gap_s": None, "travel_kmh": None,
                          "baseline_source": "customer", "channel": "online", "status": "approved", "mcc": "5411"}],
                        columns=COLS)
    expected = booster.predict(xgb.DMatrix(featurize(rows), feature_names=list(FEATURES)), iteration_range=(0, 4))
    assert np.allclose(score(rows, booster, 3).to_numpy(), expected)
