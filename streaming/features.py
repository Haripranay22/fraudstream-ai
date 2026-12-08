"""Model features (Stage 2, #76). Pure Python, the same code for training and for the stream.

Built like rules.py: two keyed steps with JSON-able state, so a Spark job can run them with the
same transformWithStateInPandas plumbing, and ml/ can replay a dataset through them without
Spark. One code path for training and serving = no training/serving skew.

- `customer_features`, keyed by customer_id: card windows, travel, amount baseline, novelty.
- `merchant_features`, keyed by merchant_id: card testing seen from the merchant.

Every feature looks only at txns *before* this one in event time (trailing windows, this txn
excluded), plus this txn's own fields. A late txn sees the history stored before it arrived.
None = not defined (no previous txn / no previous in-store txn); XGBoost treats it as missing.
"""

from __future__ import annotations

from streaming.rules import (COLD_START_MIN_TXNS, LATE_S, PROBE_MAX_AMOUNT, baseline, haversine_km,
                             learn_baseline, new_customer_state)

# The model's inputs, in order (#76). mcc is categorical; everything else is a number.
NUMERIC = ("secs_since_last", "card_n_5m", "card_n_1h", "card_n_24h", "card_merchants_1h",
           "card_small_10m", "card_declines_10m", "card_declines_24h",
           "km_from_last_store", "kmh_from_last_store",
           "amount_ratio", "cold_start", "new_merchant", "new_mcc",
           "merch_declined_cards_10m", "merch_n_1h",
           "amount", "online", "declined")
CATEGORICAL = ("mcc",)
FEATURES = NUMERIC + CATEGORICAL

# Feature windows (#76). Own constants, not the rules': changing a rule must not move a feature.
W_5M, W_10M, W_1H, W_24H = 5 * 60, 10 * 60, 60 * 60, 24 * 3600
CARD_KEEP_S = W_24H + LATE_S            # longest card window + how late a txn can be
MERCHANT_KEEP_S = W_1H + LATE_S
MIN_HOURS = 1 / 60                       # km/h over at least 1 minute: same-second txns aren't infinite speed


def _order(txns: list[dict]) -> list[dict]:
    return sorted(txns, key=lambda t: (t["event_time"], t["txn_id"]))


def _before(rows: list, ts: float, window_s: float) -> list:
    """Stored rows with event_time in [ts - window, ts): strictly before this txn."""
    return [r for r in rows if ts - window_s <= r[0] < ts]


# ---- per customer ----------------------------------------------------------------------------
def new_state() -> dict:
    s = new_customer_state()      # "cat" + "level": the amount baseline, same as the rules
    s.update({"cards": {}, "merchants": [], "mccs": []})
    return s


def customer_features(state: dict | None, txns: list[dict], norms: dict[str, float]
                      ) -> tuple[dict, dict[str, dict]]:
    """Features for one customer's new txns. Returns (new state, {txn_id: features}).
    Txn dicts as in rules.score_customer."""
    state = state or new_state()
    merchants, mccs = set(state["merchants"]), set(state["mccs"])
    out: dict[str, dict] = {}
    for t in _order(txns):
        ts, amount = t["event_time"], t["amount"]
        # history: [event_time, amount, declined, merchant_id]; last_store: [event_time, lat, lon]
        card = state["cards"].setdefault(t["card_id"], {"history": [], "last_store": None})
        hist = card["history"]
        h5m, h10m, h1h, h24h = (_before(hist, ts, w) for w in (W_5M, W_10M, W_1H, W_24H))
        prev = [r[0] for r in hist if r[0] < ts]
        f = {
            "secs_since_last": ts - max(prev) if prev else None,
            "card_n_5m": len(h5m), "card_n_1h": len(h1h), "card_n_24h": len(h24h),
            "card_merchants_1h": len({r[3] for r in h1h}),
            "card_small_10m": sum(r[1] <= PROBE_MAX_AMOUNT for r in h10m),
            "card_declines_10m": sum(r[2] for r in h10m),
            "card_declines_24h": sum(r[2] for r in h24h),
            "km_from_last_store": None, "kmh_from_last_store": None,
        }
        in_store = t["channel"] == "in_store" and t["lat"] is not None and t["lon"] is not None
        ref = card["last_store"]
        if in_store and ref is not None and ref[0] <= ts:
            km = haversine_km(ref[1], ref[2], t["lat"], t["lon"])
            f["km_from_last_store"] = km
            f["kmh_from_last_store"] = km / max((ts - ref[0]) / 3600, MIN_HOURS)
        if in_store and (ref is None or ts >= ref[0]):       # a late txn never replaces a newer one
            card["last_store"] = [ts, t["lat"], t["lon"]]

        base = baseline(state, t["mcc"], norms)
        f["amount_ratio"] = amount / base if base else None
        f["cold_start"] = int(state["cat"].get(t["mcc"], (0.0, 0))[1] < COLD_START_MIN_TXNS)
        f["new_merchant"] = int(t["merchant_id"] not in merchants)
        f["new_mcc"] = int(t["mcc"] not in mccs)
        f.update(amount=amount, online=int(t["channel"] == "online"),
                 declined=int(t["status"] == "declined"), mcc=t["mcc"])

        hist.append([ts, amount, t["status"] == "declined", t["merchant_id"]])
        if t["status"] != "declined":
            learn_baseline(state, t["mcc"], amount, norms)
        merchants.add(t["merchant_id"])
        mccs.add(t["mcc"])
        state["max_ts"] = max(state["max_ts"], ts)
        out[t["txn_id"]] = f

    horizon = state["max_ts"] - CARD_KEEP_S
    for card in state["cards"].values():
        card["history"] = [r for r in card["history"] if r[0] >= horizon]
    state["merchants"], state["mccs"] = sorted(merchants), sorted(mccs)
    return state, out


# ---- per merchant ----------------------------------------------------------------------------
def new_merchant_state() -> dict:
    return {"history": [], "max_ts": 0.0}   # history: [event_time, card_id, small_declined]


def merchant_features(state: dict | None, txns: list[dict]) -> tuple[dict, dict[str, dict]]:
    """merch_declined_cards_10m, merch_n_1h for each new txn at this merchant."""
    state = state or new_merchant_state()
    out: dict[str, dict] = {}
    for t in _order(txns):
        ts = t["event_time"]
        h10m, h1h = _before(state["history"], ts, W_10M), _before(state["history"], ts, W_1H)
        out[t["txn_id"]] = {"merch_declined_cards_10m": len({r[1] for r in h10m if r[2]}),
                            "merch_n_1h": len(h1h)}
        small_declined = t["status"] == "declined" and t["amount"] <= PROBE_MAX_AMOUNT
        state["history"].append([ts, t["card_id"], small_declined])
        state["max_ts"] = max(state["max_ts"], ts)
    horizon = state["max_ts"] - MERCHANT_KEEP_S
    state["history"] = [r for r in state["history"] if r[0] >= horizon]
    return state, out
