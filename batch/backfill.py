"""3.05 backfill (#72, #104): score the valid transactions the stream never scored, and publish them.

Run: python -m batch.backfill   (Airflow runs it daily after score_stream, before the Snowflake load)

Who gets here: txns that arrived later than the 10-min watermark (#65, #66). Spark drops them and only counts them.
How: rebuild every card's history from transactions.raw (sorted by event time), run the SAME rules (rules_core,
via evaluation.replay) with the nightly profiles, and keep only the missing txns. They go to transactions.scored
(+ alerts if not allow) with rules_version "<version>-backfill", so analysts can tell them apart.
Idempotent: a txn already on transactions.scored is never re-sent; raw txns older than the scored topic's 7-day
retention are skipped (`unscored`). Messages ingest would quarantine are never scored (`rejected`). The shadow model is not run here (null score).
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

import pandas as pd

from evaluation.replay import replay, with_baselines
from loader.kafka_read import read_topic
from streaming.rules_core import ALLOW, DEFAULT, RULES_VERSION
from streaming.schemas import (ALERT_FIELDS, CHANNELS, ID_FIELDS, MAX_AMOUNT, MAX_FUTURE_SKEW_S, NULLABLE,
                               RAW_FIELDS, SCORED_FIELDS, STATUSES, TOPIC_ALERTS, TOPIC_RAW, TOPIC_SCORED)

BACKFILL_VERSION = f"{RULES_VERSION}-backfill"
TS_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def _number(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def rejected(key: str | None, v, ts_ms: int) -> str | None:
    """Why ingest would quarantine this message (the same checks as streaming/ingest.py `_error`), or None."""
    if not isinstance(v, dict):
        return "not_json"
    if sorted(v) != sorted(RAW_FIELDS):
        return "schema_mismatch"
    if _number(v["amount"]) and abs(v["amount"]) >= MAX_AMOUNT:
        return "bad_value"
    required = [f for f in RAW_FIELDS if f not in NULLABLE]
    if (any(v[f] is None for f in required) or not _number(v["amount"])
            or any(not isinstance(v[f], str) for f in required if f != "amount")
            or any(v[f] is not None and not _number(v[f]) for f in NULLABLE)):
        return "null_or_bad_type"
    try:
        t = datetime.strptime(v["event_time"], TS_FORMAT).replace(tzinfo=timezone.utc)
    except ValueError:
        return "bad_event_time"
    if t.timestamp() > ts_ms / 1000 + MAX_FUTURE_SKEW_S:
        return "future_event_time"
    if v["channel"] not in CHANNELS or v["status"] not in STATUSES or v["amount"] <= 0:
        return "bad_value"
    if abs(round(v["amount"], 2) - v["amount"]) > 1e-9:
        return "bad_value"                  # fractional cents
    if any(v[f].strip() == "" for f in ID_FIELDS):
        return "bad_value"
    lat, lon = v["lat"], v["lon"]
    if ((v["channel"] == "in_store" and (lat is None or lon is None))
            or (lat is not None and not -90 <= lat <= 90) or (lon is not None and not -180 <= lon <= 180)):
        return "bad_value"
    if key != v["card_id"]:
        return "key_mismatch"
    return None


def valid_txns(raw: list[tuple]) -> pd.DataFrame:
    """Raw messages that ingest would accept (`rejected` is None), first copy per txn_id.
    Quarantined messages are never scored, by the stream or here."""
    rows, seen = [], set()
    for _, key, v, ts_ms in raw:
        if rejected(key, v, ts_ms) or v["txn_id"] in seen:
            continue
        seen.add(v["txn_id"])
        rows.append({**v, "kafka_ts_ms": ts_ms})
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["event_time"] = pd.to_datetime(df["event_time"], format=TS_FORMAT)
    df["amount"] = df["amount"].astype(float)
    return df


def unscored(txns: pd.DataFrame, scored: dict[str, dict]) -> set[str]:
    """Valid txns with no scored record. transactions.scored keeps 7 days, raw keeps 30 (#20): a raw txn older than
    the oldest scored record still in Kafka can't be proven unscored, so it is skipped instead of re-sent daily."""
    if txns.empty:
        return set()
    if scored:
        oldest = min(pd.Timestamp(s["kafka_ts"]).value // 10**6 for s in scored.values() if s.get("kafka_ts"))
        txns = txns[txns["kafka_ts_ms"] >= oldest]
    return set(txns["txn_id"]) - set(scored)


def iso(ts: pd.Timestamp | datetime) -> str:
    return pd.Timestamp(ts).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def scored_records(txns: pd.DataFrame, decisions: pd.DataFrame, scored_at: datetime) -> list[dict]:
    """Rows shaped exactly like transactions.scored (SCORED_FIELDS)."""
    df = txns.merge(decisions, on="txn_id")
    out = []
    for r in df.to_dict("records"):
        rec = {f: r.get(f) for f in RAW_FIELDS}
        rec["event_time"] = iso(r["event_time"])
        rec.update({k: (None if pd.isna(r[k]) else r[k]) if not isinstance(r[k], list) else r[k]
                    for k in ("baseline_source", "baseline_mean", "amount_ratio", "card_txns_10m", "card_probes_10m",
                              "card_probe_declines_10m", "travel_km", "travel_gap_s", "travel_kmh", "reasons", "action")})
        rec.update({"rules_version": BACKFILL_VERSION, "model_score": None, "model_version": None,
                    "kafka_ts": iso(pd.Timestamp(r["kafka_ts_ms"], unit="ms")), "scored_at": iso(scored_at)})
        out.append({f: rec[f] for f in SCORED_FIELDS})
    return out


def alert_record(s: dict) -> dict:
    a = {f: None for f in ALERT_FIELDS}
    a.update({"alert_id": f"txn:{s['txn_id']}", "alert_type": "txn", "entity_id": s["card_id"], "action": s["action"],
              "reasons": s["reasons"], "event_time": s["event_time"], "txn_id": s["txn_id"], "card_id": s["card_id"],
              "customer_id": s["customer_id"], "merchant_id": s["merchant_id"], "amount": s["amount"],
              "rules_version": s["rules_version"], "scored_at": s["scored_at"]})
    return a


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profiles", default="data/profiles")
    ap.add_argument("--dry-run", action="store_true", help="report what would be sent; send nothing")
    args = ap.parse_args()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    txns = valid_txns(read_topic(bootstrap, TOPIC_RAW))
    scored = {v["txn_id"]: v for _, _, v, _ in read_topic(bootstrap, TOPIC_SCORED) if isinstance(v, dict)}
    alerted = {v["txn_id"] for _, _, v, _ in read_topic(bootstrap, TOPIC_ALERTS)
               if isinstance(v, dict) and v.get("alert_type") == "txn"}
    missing = unscored(txns, scored)
    print(f"valid raw txns {len(txns):,} | already scored {len(scored):,} | to backfill {len(missing):,}")

    records = []
    if missing:
        base = with_baselines(txns, pd.read_parquet(f"{args.profiles}/customer_category"),
                              pd.read_parquet(f"{args.profiles}/category"))
        decisions, _ = replay(base, DEFAULT)             # every card's full history, so windows see the past
        records = scored_records(txns[txns["txn_id"].isin(missing)], decisions, datetime.now(timezone.utc))
    # Alerts: every non-allow scored txn needs one, whoever scored it. Covers a crash between the scored and alert
    # writes, in the stream (#87) or in an earlier backfill run (found in the 4.x Airflow test).
    alerts = [alert_record(r) for r in [*scored.values(), *records]
              if r["action"] != ALLOW and r["txn_id"] not in alerted]
    print(f"backfill: {len(records):,} scored, {len(alerts):,} alerts to send ({BACKFILL_VERSION} for new scores)")
    if not records and not alerts:
        return 0
    if args.dry_run:
        return 0

    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    failed: list[str] = []

    def on_delivery(err, msg) -> None:     # a message that runs out of retries is reported here, not by flush()
        if err is not None:
            failed.append(f"{msg.topic()}: {err}")

    def send(topic: str, key: str, value: dict) -> None:
        while True:
            try:
                p.produce(topic, key=key, value=json.dumps(value), on_delivery=on_delivery)
                p.poll(0)
                return
            except BufferError:      # local queue full: wait for deliveries, retry, never drop (#49)
                p.poll(1.0)

    for r in records:
        send(TOPIC_SCORED, r["card_id"], r)
    for a in alerts:
        send(TOPIC_ALERTS, a["entity_id"], a)
    left = p.flush(120)
    if left or failed:
        raise SystemExit(f"backfill: {left} messages still queued, {len(failed)} failed, e.g. {failed[:3]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
