"""2.09 model features: ONE function for training and for the stream (no train/serve skew, #91).

Input = rows shaped like transactions.scored (SCORED_FIELDS). Every feature is known when the txn is scored:
the rule features are trailing windows on event time (#75, #76) and the baseline is the nightly snapshot (#74).
Left out on purpose:
  action, reasons, rules_version   they copy the rules: the model would learn to imitate them (2.06 review)
  model_score, model_version       the model's own output
  kafka_ts, scored_at              processing time, not event time
  txn/card/customer/merchant ids   memorise entities instead of behaviour
  lat, lon                         raw position without the customer's home = memorises cities
  everything in fraud.labels       the target
"""

from __future__ import annotations

import numpy as np
import pandas as pd

MCCS = ("5411", "5541", "5812", "4111", "5311", "5732", "4511", "5815", "8398")   # categories in the data (one-hot)

NUMERIC = ("amount", "amount_ratio", "card_txns_10m", "card_probes_10m", "card_probe_declines_10m",
           "travel_km", "travel_gap_s", "travel_kmh")
FEATURES = (NUMERIC + ("log_amount", "baseline_is_customer", "is_online", "is_declined")
            + tuple(f"mcc_{m}" for m in MCCS))
EXCLUDED = ("action", "reasons", "rules_version", "model_score", "model_version", "kafka_ts", "scored_at", "txn_id", "card_id", "customer_id",
            "merchant_id", "lat", "lon", "fraud_pattern", "attack_id", "attack_seq", "label_time")


def featurize(rows: pd.DataFrame) -> pd.DataFrame:
    """Scored-shaped rows -> model matrix with exactly FEATURES (NaN = unknown; XGBoost handles it)."""
    out = pd.DataFrame(index=rows.index)
    for c in NUMERIC:
        out[c] = pd.to_numeric(rows[c], errors="coerce").astype(float)
    out["log_amount"] = np.log1p(out["amount"])
    src = rows["baseline_source"]
    out["baseline_is_customer"] = np.where(src.isna(), np.nan, (src == "customer").astype(float))
    out["is_online"] = (rows["channel"] == "online").astype(float)
    out["is_declined"] = (rows["status"] == "declined").astype(float)
    mcc = rows["mcc"].astype(str)
    for m in MCCS:
        out[f"mcc_{m}"] = (mcc == m).astype(float)
    return out[list(FEATURES)]
