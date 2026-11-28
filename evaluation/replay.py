"""Offline rule replay for the threshold sweep (2.08, #88): rules_core over clean txns sorted by event time.

Same logic as the stream, but no micro-batches: a late txn always counts for its card's later txns, which in the
stream depends on batch grouping (2.07). The report shows how closely v1-replay matches v1-stream.
"""

from __future__ import annotations

import pandas as pd

from streaming.rules_core import (CardState, MerchantState, RuleConfig, amount_spike, card_step, merchant_step,
                                  strongest)


CHUNK = 8   # txns per card_step call; small so trailing state stays small (O(n) instead of O(n^2) per card)


def with_baselines(txns: pd.DataFrame, cust: pd.DataFrame, pop: pd.DataFrame) -> pd.DataFrame:
    """Join the nightly snapshots (profiles.py) for each txn's own day, as rules.with_profiles does."""
    df = txns.copy()
    df["as_of_date"] = df["event_time"].dt.normalize()
    cust, pop = cust.copy(), pop.copy()
    for p in (cust, pop):
        p["as_of_date"] = pd.to_datetime(p["as_of_date"])
    df = df.merge(cust, on=["as_of_date", "customer_id", "mcc"], how="left")
    return df.merge(pop, on=["as_of_date", "mcc"], how="left")


def _events(g: pd.DataFrame, t: pd.Series) -> list[dict]:
    return [{"txn_id": r.txn_id, "card_id": r.card_id, "t": ts, "amount": r.amount, "status": r.status,
             "channel": r.channel, "lat": None if pd.isna(r.lat) else r.lat, "lon": None if pd.isna(r.lon) else r.lon}
            for r, ts in zip(g.itertuples(index=False), t)]


def replay(txns: pd.DataFrame, cfg: RuleConfig) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(decisions: txn_id, action, reasons) and (merchant alerts: merchant_id, event_time, card_ids)."""
    df = txns.sort_values(["event_time", "txn_id"])
    t = (df["event_time"] - pd.Timestamp("1970-01-01")).dt.total_seconds()
    df = df.assign(_t=t)

    card_hits: dict[str, list] = {}
    for _, g in df.groupby("card_id", sort=False):
        state, events = CardState(), _events(g, g["_t"])
        for i in range(0, len(events), CHUNK):      # state is trimmed after each call, as after each micro-batch
            for r in card_step(state, events[i:i + CHUNK], cfg):
                card_hits[r["txn_id"]] = r["hits"]

    rows = []
    for r in df.itertuples(index=False):
        _, _, spike = amount_spike(r.amount, r.channel, None if pd.isna(r.cust_mean) else r.cust_mean,
                                   None if pd.isna(r.cust_count) else int(r.cust_count),
                                   None if pd.isna(r.pop_mean) else r.pop_mean, cfg)
        hits = card_hits[r.txn_id] + spike
        rows.append((r.txn_id, strongest([a for _, a in hits]), [c for c, _ in hits]))
    decisions = pd.DataFrame(rows, columns=["txn_id", "action", "reasons"])

    alerts = []
    probes = df[df["amount"] <= cfg.probe_max_amount]
    for merchant, g in probes.groupby("merchant_id", sort=False):
        state, events = MerchantState(), _events(g, g["_t"])
        found = [a for i in range(0, len(events), CHUNK) for a in merchant_step(merchant, state, events[i:i + CHUNK], cfg)]
        for a in found:
            alerts.append({"merchant_id": merchant, "event_time": pd.Timestamp("1970-01-01") + pd.Timedelta(seconds=a["t"]),
                           "card_ids": a["card_ids"]})
    return decisions, pd.DataFrame(alerts, columns=["merchant_id", "event_time", "card_ids"])
