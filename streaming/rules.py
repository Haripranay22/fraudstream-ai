"""2.05 rules on Spark: wraps the plain-Python logic in rules_core.py in stateful streaming.

  score(txns, cust_profiles, pop_profiles)  -> one scored row per txn: features + reasons + action
  merchant_alerts(txns)                     -> one alert per merchant under card testing (#78)

`txns` = the clean, deduped stream from ingest.read_transactions() (watermark already set).
Per-card state (recent txns, last in-store location, testing flag) lives in Spark's state store, keyed by card_id
(applyInPandasWithState). The amount baseline comes from the nightly profile tables (profiles.py, #74 option B)
through a stream-static join. 2.06 writes these streams to Kafka.
"""

from __future__ import annotations

from typing import Iterator

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

from streaming.rules_core import (DEFAULT, RULES_VERSION, CardState, MerchantState, RuleConfig, amount_spike,
                                  card_state_ttl_s, card_step, merchant_keep_s, merchant_step, strongest)

STATE_SCHEMA = T.StructType([T.StructField("json", T.StringType())])   # rules_core state, serialized

FEATURE_FIELDS = [
    T.StructField("baseline_source", T.StringType()),     # customer | population | null (no snapshot: spike rule silent)
    T.StructField("baseline_mean", T.DoubleType()),       # amount spike baseline
    T.StructField("amount_ratio", T.DoubleType()),
    T.StructField("card_txns_10m", T.IntegerType()),
    T.StructField("card_probes_10m", T.IntegerType()),
    T.StructField("card_probe_declines_10m", T.IntegerType()),
    T.StructField("travel_km", T.DoubleType()),            # from the card's previous in-store txn
    T.StructField("travel_gap_s", T.DoubleType()),
    T.StructField("travel_kmh", T.DoubleType()),           # null when both txns have the same event_time
    T.StructField("reasons", T.ArrayType(T.StringType())),
    T.StructField("action", T.StringType()),
    T.StructField("rules_version", T.StringType()),
    T.StructField("model_score", T.DoubleType()),          # shadow mode (#95): logged, never changes `action`
    T.StructField("model_version", T.StringType()),
]

ALERT_SCHEMA = T.StructType([
    T.StructField("merchant_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),        # the probe that tipped it over
    T.StructField("trigger_txn_id", T.StringType()),
    T.StructField("distinct_cards", T.IntegerType()),
    T.StructField("decline_share", T.DoubleType()),
    T.StructField("card_ids", T.ArrayType(T.StringType())),
    T.StructField("reason", T.StringType()),
    T.StructField("action", T.StringType()),
    T.StructField("rules_version", T.StringType()),
])

EPOCH = pd.Timestamp("1970-01-01")


def _epoch_s(ts: pd.Series) -> pd.Series:
    if getattr(ts.dt, "tz", None) is not None:
        ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
    return (ts - EPOCH).dt.total_seconds()


def _num(x) -> float | None:
    return None if x is None or pd.isna(x) else float(x)


def _require_utc(df: DataFrame) -> None:
    """Spark hands pandas naive timestamps in the session time zone; epoch + to_date below assume UTC."""
    tz = df.sparkSession.conf.get("spark.sql.session.timeZone")
    if tz not in ("UTC", "Etc/UTC", "GMT"):
        raise RuntimeError(f"set spark.sql.session.timeZone=UTC (is {tz})")


def _set_timeout(state: GroupState, newest_t: float, ttl_s: float) -> None:
    """Expire the key's state ttl_s of event time after its newest txn (never before the current watermark)."""
    state.setTimeoutTimestamp(max(int((newest_t + ttl_s) * 1000), state.getCurrentWatermarkMs() + 1))


def with_profiles(txns: DataFrame, cust_profiles: DataFrame, pop_profiles: DataFrame) -> DataFrame:
    """Stream-static join: the profile snapshot for the txn's own day (built from earlier days only)."""
    return (txns.withColumn("as_of_date", F.to_date("event_time"))
            .join(cust_profiles, ["as_of_date", "customer_id", "mcc"], "left")
            .join(pop_profiles, ["as_of_date", "mcc"], "left"))


class ShadowModel:
    """XGBoost loaded lazily, once per Python worker (#95). Same featurize() as training (#91).
    It must never break the rules: any error -> null score + a log line (#97). model_version carries the file's
    content hash, so a model file changed between a crash and a restart shows up as a different version."""

    def __init__(self, path: str):
        self.path, self.booster, self.meta, self.version = path, None, None, None

    @staticmethod
    def check(path: str) -> str:
        """Driver-side: both files exist, the hash matches, xgboost imports. Returns the version string."""
        import hashlib
        import json

        import xgboost  # noqa: F401  (fails here, on the driver, instead of inside a task)
        with open(f"{path}.meta.json") as f:
            meta = json.load(f)
        with open(f"{path}.json", "rb") as f:
            sha = hashlib.sha256(f.read()).hexdigest()
        if meta.get("sha256") and meta["sha256"] != sha:
            raise RuntimeError(f"{path}.json does not match its meta file (sha256): retrain or restore it")
        return f"{meta['model_version']}@{sha[:8]}"

    def _load(self) -> None:
        import json

        import xgboost as xgb
        self.version = self.check(self.path)
        with open(f"{self.path}.meta.json") as f:
            self.meta = json.load(f)
        self.booster = xgb.Booster()
        self.booster.load_model(f"{self.path}.json")
        self.booster.set_param({"nthread": 1})   # one thread per pandas worker: Spark already runs 3 in parallel

    def predict(self, rows: pd.DataFrame) -> tuple[pd.Series, str | None]:
        try:
            import xgboost as xgb

            from ml.features import FEATURES, featurize
            if self.booster is None:
                self._load()
            dm = xgb.DMatrix(featurize(rows), feature_names=list(FEATURES))
            p = self.booster.predict(dm, iteration_range=(0, self.meta["best_iteration"] + 1))
            return pd.Series(p, index=rows.index, dtype=float), self.version
        except Exception as e:  # noqa: BLE001  shadow mode: log and carry on, the rules still decide
            print(f"[shadow model] scoring skipped: {type(e).__name__}: {e}", flush=True)
            return pd.Series(np.nan, index=rows.index, dtype=float), None


def _card_fn(cfg: RuleConfig, model_path: str | None = None):
    ttl = card_state_ttl_s(cfg)
    model = ShadowModel(model_path) if model_path else None

    def fn(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        if state.hasTimedOut:
            state.remove()
            return
        pdf = pd.concat(list(pdfs), ignore_index=True)
        st = CardState.from_json(state.get[0] if state.exists else None)
        t = _epoch_s(pdf["event_time"])
        events = [{"txn_id": r.txn_id, "t": float(ts), "amount": float(r.amount), "status": r.status,
                   "channel": r.channel, "lat": _num(r.lat), "lon": _num(r.lon)}
                  for r, ts in zip(pdf.itertuples(index=False), t)]
        by_id = {r["txn_id"]: r for r in card_step(st, events, cfg)}

        rows = []
        for r in pdf.itertuples(index=False):
            c = by_id[r.txn_id]
            cust_count = _num(r.cust_count)
            baseline, ratio, spike_hits = amount_spike(float(r.amount), r.channel, _num(r.cust_mean),
                                                       None if cust_count is None else int(cust_count),
                                                       _num(r.pop_mean), cfg)
            source = (None if baseline is None else
                      "customer" if (cust_count or 0) >= cfg.spike_min_history else "population")
            hits = c["hits"] + spike_hits
            rows.append({"baseline_source": source, "baseline_mean": baseline, "amount_ratio": ratio,
                         "card_txns_10m": c["card_txns_10m"], "card_probes_10m": c["card_probes_10m"],
                         "card_probe_declines_10m": c["card_probe_declines_10m"],
                         "travel_km": c["travel_km"], "travel_gap_s": c["travel_gap_s"], "travel_kmh": c["travel_kmh"],
                         "reasons": [code for code, _ in hits], "action": strongest([a for _, a in hits]),
                         "rules_version": RULES_VERSION})
        state.update((st.to_json(),))
        # st.recent is never empty here: card_step just appended this batch's txns
        newest = max([x["t"] for x in st.recent] + ([st.last_instore["t"]] if st.last_instore else []))
        _set_timeout(state, newest, ttl)
        out = pd.concat([pdf.reset_index(drop=True), pd.DataFrame(rows)], axis=1)
        if model:
            out["model_score"], out["model_version"] = model.predict(out)
        else:
            out["model_score"], out["model_version"] = np.nan, None
        yield out

    return fn


def score(txns: DataFrame, cust_profiles: DataFrame, pop_profiles: DataFrame, cfg: RuleConfig = DEFAULT,
          model_path: str | None = None) -> DataFrame:
    """Scored txns: every input column, the profile columns, the rule features, `reasons`, `action`.
    Needs the snapshot for the txn's own day: in production the nightly job writes tomorrow's before midnight.
    The profile files are listed when the query starts: restart the query to pick up new snapshots."""
    _require_utc(txns)
    enriched = with_profiles(txns, cust_profiles, pop_profiles)
    out_schema = T.StructType(enriched.schema.fields + FEATURE_FIELDS)
    return enriched.groupBy("card_id").applyInPandasWithState(
        _card_fn(cfg, model_path), out_schema, STATE_SCHEMA, "append", GroupStateTimeout.EventTimeTimeout)


def _merchant_fn(cfg: RuleConfig):
    keep = merchant_keep_s(cfg)

    def fn(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        if state.hasTimedOut:
            state.remove()
            return
        pdf = pd.concat(list(pdfs), ignore_index=True)
        st = MerchantState.from_json(state.get[0] if state.exists else None)
        t = _epoch_s(pdf["event_time"])
        events = [{"txn_id": r.txn_id, "card_id": r.card_id, "t": float(ts), "status": r.status}
                  for r, ts in zip(pdf.itertuples(index=False), t)]
        alerts = merchant_step(key[0], st, events, cfg)
        state.update((st.to_json(),))
        _set_timeout(state, max(x["t"] for x in st.probes), keep)
        if alerts:
            out = pd.DataFrame(alerts)
            out["event_time"] = EPOCH + pd.to_timedelta(out.pop("t"), unit="s")
            out["rules_version"] = RULES_VERSION
            yield out[[f.name for f in ALERT_SCHEMA.fields]]

    return fn


def merchant_alerts(txns: DataFrame, cfg: RuleConfig = DEFAULT) -> DataFrame:
    """Card testing per merchant (#78): only probe-sized txns go into merchant state."""
    _require_utc(txns)
    probes = txns.where(F.col("amount") <= F.lit(cfg.probe_max_amount)).select(
        "merchant_id", "card_id", "txn_id", "status", "event_time")
    return probes.groupBy("merchant_id").applyInPandasWithState(
        _merchant_fn(cfg), ALERT_SCHEMA, STATE_SCHEMA, "append", GroupStateTimeout.EventTimeTimeout)
