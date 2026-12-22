"""5.01 the whitelist (#108): the ONLY SQL the explainer can run. The model picks a query by name and fills its
parameters; it never writes SQL. rule_track_record is run by explain() itself, not by the model (#123). Every query is read-only, parameter-bound, row-limited, and reads MARTS (plus
aggregate rule stats from EVAL). No query returns a transaction's own fraud label: an analyst explaining a live
alert can't know the outcome yet, so neither can the model.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from dotenv import load_dotenv

from streaming import rules_core as rc
from streaming.rules_core import DEFAULT

load_dotenv()   # DB is read at import: without this, a SNOWFLAKE_DATABASE set only in .env would be ignored
DB = os.environ.get("SNOWFLAKE_DATABASE", "FRAUDSTREAM")


REASON_CODES = (rc.VEL_5_IN_10M, rc.IMPOSSIBLE_TRAVEL, rc.AMOUNT_5X_NORM, rc.CARD_TEST_PROBE, rc.CARD_TEST_FOLLOWUP,
                rc.CARD_TEST_MERCHANT)


@dataclass(frozen=True)
class Query:
    name: str
    description: str                 # what the model reads to choose it
    params: dict[str, str]           # name -> regex the value must match
    sql: str                         # %(name)s binds only
    enums: dict[str, tuple] | None = None   # params that must come from a fixed list
    model_tool: bool = True          # False = only our code runs it; never offered to the model (#123)


QUERIES = {q.name: q for q in [
    Query("alert_detail",
          "The alert and its transaction: action, reason codes, amount, merchant, channel, status, event time, and the "
          "rule features the stream computed (amount ratio vs baseline, card txns/probes in 10 min, travel km/gap/speed, "
          "shadow model score). For merchant alerts: distinct cards and decline share.",
          {"alert_id": r"(txn|merchant):[A-Za-z0-9_:-]{1,80}"},
          f"""SELECT a.alert_id, a.alert_type, a.action, a.reasons, a.event_time, a.amount, a.merchant_id,
                     a.card_id, a.customer_id, a.distinct_cards, a.decline_share, a.rules_version,
                     f.mcc, f.channel, f.status, f.lat, f.lon, f.baseline_source, f.baseline_mean, f.amount_ratio,
                     f.card_txns_10m, f.card_probes_10m, f.card_probe_declines_10m,
                     f.travel_km, f.travel_gap_s, f.travel_kmh, f.model_score
              FROM {DB}.MARTS.FCT_ALERTS a
              LEFT JOIN {DB}.MARTS.FCT_TRANSACTIONS f ON a.txn_id = f.txn_id AND a.alert_type = 'txn'
              WHERE a.alert_id = %(alert_id)s LIMIT 1"""),
    Query("card_recent_txns",
          "The card's last 10 transactions up to and including the given time (event time order): time, amount, "
          "merchant, category, channel, status, location, and the stream's action.",
          {"card_id": r"card_[0-9]{1,12}", "until": r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?"},
          f"""SELECT event_time, amount, merchant_id, mcc, channel, status, lat, lon, action
              FROM {DB}.MARTS.FCT_TRANSACTIONS
              WHERE card_id = %(card_id)s AND event_time <= %(until)s::TIMESTAMP_NTZ
              ORDER BY event_time DESC LIMIT 10"""),
    Query("customer_category_history",
          "The customer's approved spending in one merchant category before the given time: number of txns, "
          "average, and largest amount (their 'normal').",
          {"customer_id": r"cust_[0-9]{1,12}", "mcc": r"[0-9]{4}", "until": r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?"},
          f"""SELECT COUNT(*) AS txns, ROUND(AVG(amount), 2) AS avg_amount, MAX(amount) AS max_amount
              FROM {DB}.MARTS.FCT_TRANSACTIONS
              WHERE customer_id = %(customer_id)s AND mcc = %(mcc)s AND status = 'approved'
                AND event_time < %(until)s::TIMESTAMP_NTZ"""),
    Query("merchant_profile",
          "A merchant's category, main channel, total txns, distinct cards and overall decline rate.",
          {"merchant_id": r"merch_[0-9]{1,12}"},
          f"""SELECT merchant_id, mcc, main_channel, txns, cards, ROUND(decline_rate, 4) AS decline_rate
              FROM {DB}.MARTS.DIM_MERCHANTS WHERE merchant_id = %(merchant_id)s"""),
    Query("rule_track_record",
          "How often a reason code's hits turned out to be fraud, over all evaluated days (aggregate only). "
          "Pass the exact reason code from alert_detail.reasons.",
          {"reason": "|".join(REASON_CODES)},
          f"""SELECT reason, SUM(hits) AS hits, SUM(fraud_hits) AS fraud_hits,
                     ROUND(SUM(fraud_hits) / NULLIF(SUM(hits), 0), 4) AS precision
              FROM {DB}.EVAL.EVAL_RULE_PERFORMANCE WHERE reason = %(reason)s GROUP BY reason""",
          enums={"reason": REASON_CODES}, model_tool=False),
    Query("rule_definitions",
          "The thresholds of every rule (rules-v1): what makes each reason code fire, and its action.",
          {}, ""),          # static: answered from rules_core, no SQL
]}

APP_LATEST_ALERTS = f"""SELECT alert_id, alert_type, action, reasons, event_time, amount, entity_id
                        FROM {DB}.MARTS.FCT_ALERTS ORDER BY event_time DESC LIMIT 50"""   # the app's list, not a tool

# Performance tab (app only, never given to the model): measured against the synthetic ground truth in EVAL.
APP_PERF_TOTALS = f"""SELECT COUNT(*) AS txns,
       SUM(IFF(is_fraud, 1, 0)) AS fraud_txns,
       SUM(IFF(is_fraud AND intervened, 1, 0)) AS fraud_caught,
       SUM(IFF(is_fraud, amount, 0)) AS fraud_usd,
       SUM(IFF(is_fraud AND intervened, amount, 0)) AS fraud_caught_usd,
       SUM(IFF(intervened, 1, 0)) AS flagged,
       SUM(IFF(intervened AND NOT is_fraud, 1, 0)) AS good_customers_flagged,
       MIN(event_date) AS first_day, MAX(event_date) AS last_day
FROM {DB}.EVAL.EVAL_TRANSACTIONS"""
APP_PERF_RULES = f"""SELECT reason, SUM(hits) AS hits, SUM(fraud_hits) AS fraud_hits,
       SUM(fraud_hits) / NULLIF(SUM(hits), 0) AS precision
FROM {DB}.EVAL.EVAL_RULE_PERFORMANCE GROUP BY reason ORDER BY hits DESC"""
APP_PERF_PATTERNS = f"""SELECT fraud_pattern, COUNT(*) AS fraud_txns, SUM(IFF(intervened, 1, 0)) AS caught,
       SUM(amount) AS fraud_usd, SUM(IFF(intervened, amount, 0)) AS caught_usd
FROM {DB}.EVAL.EVAL_TRANSACTIONS WHERE is_fraud GROUP BY fraud_pattern ORDER BY fraud_pattern"""
APP_PERF_DAILY = f"""SELECT event_date, dollar_recall, intervention_rate, total_cost
FROM {DB}.EVAL.EVAL_DAILY_KPIS WHERE fraud_txns > 0 ORDER BY event_date"""
APP_PERF_MODEL = f"""SELECT COUNT(model_score) AS scored_by_model FROM {DB}.MARTS.FCT_TRANSACTIONS"""
APP_PERF_COMPARE = f"""SELECT event_date, is_fraud, amount, intervened, model_score
FROM {DB}.EVAL.EVAL_TRANSACTIONS"""   # all txns, not only scored ones: an unscored fraud is a miss for the model (#72)
APP_DISPOSITION_SAVE = f"""INSERT INTO {DB}.RAW.ANALYST_DISPOSITIONS (alert_id, disposition, note, analyst, decided_at)
SELECT %(alert_id)s, %(disposition)s, %(note)s, %(analyst)s, SYSDATE()"""
# The API's write (#126): the same Idempotency-Key never adds a second row
APP_DISPOSITION_SAVE_ONCE = f"""MERGE INTO {DB}.RAW.ANALYST_DISPOSITIONS t
USING (SELECT %(key)s AS idempotency_key) s ON t.idempotency_key = s.idempotency_key
WHEN NOT MATCHED THEN INSERT (alert_id, disposition, note, analyst, decided_at, idempotency_key)
VALUES (%(alert_id)s, %(disposition)s, %(note)s, %(analyst)s, SYSDATE(), %(key)s)"""
APP_DISPOSITION_BY_KEY = f"""SELECT alert_id, disposition, note, analyst, decided_at FROM {DB}.RAW.ANALYST_DISPOSITIONS
WHERE idempotency_key = %(key)s ORDER BY decided_at LIMIT 1"""
APP_DISPOSITION_GET = f"""SELECT disposition, note, analyst, decided_at FROM {DB}.RAW.ANALYST_DISPOSITIONS
WHERE alert_id = %(alert_id)s ORDER BY decided_at DESC LIMIT 1"""
APP_DISPOSITION_SUMMARY = f"""WITH latest AS (
  SELECT d.alert_id, d.disposition, a.reasons FROM {DB}.RAW.ANALYST_DISPOSITIONS d
  LEFT JOIN {DB}.MARTS.FCT_ALERTS a USING (alert_id)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY d.alert_id ORDER BY d.decided_at DESC) = 1)
SELECT disposition, COUNT(*) AS alerts FROM latest GROUP BY disposition"""


def rule_definitions() -> list[dict]:
    c = DEFAULT
    return [
        {"reason": "VEL_5_IN_10M", "fires_when": f"{c.velocity_count} or more txns on one card within "
                                                 f"{int(c.velocity_window_s // 60)} minutes", "action": "step_up"},
        {"reason": "IMPOSSIBLE_TRAVEL", "fires_when": f"two in-store txns at least {int(c.travel_min_km)} km apart, "
                                                      f"faster than {int(c.travel_max_kmh)} km/h", "action": "decline"},
        {"reason": "AMOUNT_5X_NORM", "fires_when": f"amount at least {c.spike_ratio:g} times the customer's usual "
                                                   f"spend in the category (population norm before {c.spike_min_history} txns)",
         "action": "step_up online, review in-store"},
        {"reason": "CARD_TEST_PROBE", "fires_when": f"{c.probe_count}+ txns of ${c.probe_max_amount:g} or less within "
                                                    f"{int(c.probe_window_s // 60)} minutes, at least one declined", "action": "decline"},
        {"reason": "CARD_TEST_FOLLOWUP", "fires_when": f"any txn within {int(c.tested_flag_s // 3600)} hours after a "
                                                       "card-testing hit", "action": "step_up"},
        {"reason": "CARD_TEST_MERCHANT", "fires_when": f"{c.merchant_cards}+ distinct cards paying ${c.probe_max_amount:g} "
                                                       f"or less at one merchant within {int(c.merchant_window_s // 60)} "
                                                       f"minutes, at least {int(c.merchant_min_decline_share * 100)}% declined",
         "action": "review"},
    ]


def validate(name: str, params: dict) -> dict:
    """Reject unknown queries, unknown/missing params, and values that don't match the expected shape."""
    if name not in QUERIES:
        raise ValueError(f"unknown query {name!r}")
    q = QUERIES[name]
    if set(params) != set(q.params):
        raise ValueError(f"{name} takes {sorted(q.params)}, got {sorted(params)}")
    for k, pattern in q.params.items():
        if not isinstance(params[k], str) or not re.fullmatch(pattern, params[k]):
            raise ValueError(f"{name}.{k}: {params[k]!r} is not a valid value")
    return params


def plain(v):
    """Snowflake values -> JSON-friendly values."""
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat(sep=" ") if isinstance(v, datetime) else v.isoformat()
    return v


def tool_schemas() -> list[dict]:
    """OpenAI function-tool definitions: the whitelisted queries the model may call."""
    return [{"type": "function", "function": {
        "name": q.name, "description": q.description,
        "parameters": {"type": "object", "additionalProperties": False, "required": list(q.params),
                       "properties": {k: ({"type": "string", "enum": list(q.enums[k])} if q.enums and k in q.enums
                                          else {"type": "string", "pattern": f"^{v}$"})
                                      for k, v in q.params.items()}}}}
        for q in QUERIES.values() if q.model_tool]


BASE_FIELDS = ("alert_id", "alert_type", "action", "reasons", "event_time", "amount", "merchant_id", "card_id",
               "customer_id", "mcc", "channel", "status", "rules_version", "model_score")
RULE_FIELDS = {
    "VEL_5_IN_10M": ("card_txns_10m",),
    "IMPOSSIBLE_TRAVEL": ("travel_km", "travel_gap_s", "travel_kmh", "lat", "lon"),
    "AMOUNT_5X_NORM": ("amount_ratio", "baseline_mean", "baseline_source"),
    "CARD_TEST_PROBE": ("card_probes_10m", "card_probe_declines_10m"),
    "CARD_TEST_FOLLOWUP": ("card_probes_10m", "card_probe_declines_10m"),
    "CARD_TEST_MERCHANT": ("distinct_cards", "decline_share"),
}


def relevant(row: dict) -> dict:
    """alert_detail trimmed to what explains THIS alert: base facts + the features of the rules that fired.
    (A card-testing alert shouldn't carry a meaningless travel speed into the explanation.)"""
    reasons = row.get("reasons") or []
    keep = set(BASE_FIELDS).union(*(RULE_FIELDS.get(r, ()) for r in reasons))
    out = {k: v for k, v in row.items() if k in keep and v is not None}
    if "model_score" in out:
        out["model_score_note"] = "XGBoost shadow score, 0-1: context only, it does not decide the action"
    return out


def as_list(v):
    """Snowflake ARRAY columns arrive as JSON text."""
    if isinstance(v, str) and v.startswith("["):
        import json
        try:
            return json.loads(v)
        except ValueError:
            return v
    return v


class SnowflakeRunner:
    """Runs whitelisted queries only, as the project role (read access to MARTS/EVAL)."""

    def __init__(self, con):
        self.con = con

    def __call__(self, name: str, params: dict) -> list[dict]:
        validate(name, params)
        if name == "rule_definitions":
            return rule_definitions()
        cur = self.con.cursor()
        try:
            cur.execute(QUERIES[name].sql, params)
            cols = [d[0].lower() for d in cur.description]
            rows = [{c: (as_list(plain(v)) if c in ("reasons", "card_ids") else plain(v)) for c, v in zip(cols, row)}
                    for row in cur.fetchall()]
            if name == "alert_detail":
                rows = [relevant(r) for r in rows]
            if name == "rule_track_record" and not rows:
                rows = [{"reason": params["reason"], "note": "no evaluated hits for this rule yet: precision not available"}]
            return rows
        finally:
            cur.close()
