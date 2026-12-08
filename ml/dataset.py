"""Training/eval table: raw txns in arrival order -> features + rule codes, labels joined last.

Input is only what Kafka would hold: raw records (exactly RAW_FIELDS, in the order the stream
reads them) and fraud.labels records. Features come from streaming/features.py, rule codes from
streaming/rules.py, both computed before any label is looked at. Labels are joined at the end,
by txn_id, as the target (`fraud`) and `pattern` (for per-pattern evaluation only, never a
feature). Like the stream, each txn_id is scored once (first copy).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime, timedelta

import pandas as pd

from streaming import features, rules
from streaming.schemas import RAW_FIELDS
from streaming.settings import NORMS_PROFILE_DAYS

DAY_S = 86400


def epoch(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def mcc_norms(raw: list[dict]) -> dict[str, float]:
    """Mean approved amount per mcc over the first NORMS_PROFILE_DAYS of event time: the same
    table score_stream.py builds (#73). Look-ahead inside those days only (no attacks there)."""
    times = [epoch(r["event_time"]) for r in raw]
    cutoff = min(times) + timedelta(days=NORMS_PROFILE_DAYS).total_seconds()
    sums: dict[str, list[float]] = defaultdict(lambda: [0.0, 0])
    seen = set()
    for r, ts in zip(raw, times):
        if r["txn_id"] in seen:
            continue
        seen.add(r["txn_id"])
        if ts < cutoff and r["status"] == "approved":
            sums[r["mcc"]][0] += r["amount"]
            sums[r["mcc"]][1] += 1
    return {mcc: round(s[0] / s[1], 2) for mcc, s in sums.items()}


def build(raw: Iterable[dict], labels: list[dict], norms: dict[str, float] | None = None) -> pd.DataFrame:
    """One row per unique txn_id: txn_id, event_time, day (1 = first day of data), the model
    FEATURES, rule_codes, severity, then fraud (0/1) and pattern from the labels."""
    raw = list(raw)
    for r in raw[:1]:
        extra = set(r) - set(RAW_FIELDS)
        assert not extra, f"raw records must hold only RAW_FIELDS, got {sorted(extra)}"
    norms = mcc_norms(raw) if norms is None else norms
    start = min(epoch(r["event_time"]) for r in raw)
    cust, merch, cust_f, merch_f = {}, {}, {}, {}
    rows, seen = [], set()
    for r in raw:                      # arrival order, one txn at a time, like rules_eval's replay
        if r["txn_id"] in seen:
            continue
        seen.add(r["txn_id"])
        t = {**r, "event_time": epoch(r["event_time"])}
        c, m = t["customer_id"], t["merchant_id"]
        cust[c], codes = rules.score_customer(cust.get(c), [t], norms)
        merch[m], mcodes = rules.score_merchant(merch.get(m), [t])
        cust_f[c], f = features.customer_features(cust_f.get(c), [t], norms)
        merch_f[m], mf = features.merchant_features(merch_f.get(m), [t])
        all_codes = sorted(set(codes[t["txn_id"]] + mcodes[t["txn_id"]]))
        rows.append({"txn_id": t["txn_id"], "event_time": t["event_time"],
                     "day": int((t["event_time"] - start) // DAY_S) + 1,
                     **f[t["txn_id"]], **mf[t["txn_id"]],
                     "rule_codes": ",".join(all_codes), "severity": rules.severity(all_codes)})
    df = pd.DataFrame(rows)
    # labels last: the target and the per-pattern breakdown, never inputs
    pattern = {l["txn_id"]: l["fraud_pattern"] for l in labels}
    df["pattern"] = df["txn_id"].map(pattern)
    df["fraud"] = df["pattern"].notna().astype(int)
    return df


RULE_INPUTS = tuple(f"rule_{c}" for c in rules.CODES)      # rule hits as inputs (#79)
MODEL_INPUTS = features.FEATURES + RULE_INPUTS


def X(df: pd.DataFrame, mccs: list[str] | None = None) -> pd.DataFrame:
    """The model's input columns: the #76 allowlist + one 0/1 column per rule code (#79).

    `mccs`: the training set's mcc categories, in a fixed order. XGBoost reads a categorical by
    its code, so every table must use the same list (an mcc not in it becomes missing).
    Default: this table's own sorted mccs (tests only)."""
    x = df[list(features.FEATURES)].astype({c: "float64" for c in features.NUMERIC})
    mcc = df["mcc"].astype(str)
    x["mcc"] = pd.Categorical(mcc, categories=sorted(mcc.unique()) if mccs is None else mccs)
    codes = df["rule_codes"].str.split(",")
    for code, col in zip(rules.CODES, RULE_INPUTS):
        x[col] = codes.map(lambda cs, c=code: float(c in cs))
    return x
