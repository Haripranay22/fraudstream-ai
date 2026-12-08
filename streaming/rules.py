"""Fraud rules and reason codes (Stage 2, #68-#72). Pure Python: no Spark, no labels.

The Spark job (score_stream.py) calls these from two stateful steps:
- `score_customer`, keyed by customer_id: velocity, travel, amount spike, card testing per
  card, cash-out. Card-level rules keep one sub-state per card inside the customer's state;
  the amount baseline needs all of a customer's txns, so the key is the customer, not the card.
- `score_merchant`, keyed by merchant_id: card testing across many cards at one merchant.

State is a plain JSON-able dict, so Spark can store it as one string per key and the same
code runs unchanged in the Windows eval (tests/rules_eval.py).

Event time, not arrival time (#22, #64): each call sorts its txns by event_time. A late txn
(up to 3 h) still sees the earlier txns kept in state, but txns scored before it arrived are
not re-scored. The time windows look backwards only. Two known exceptions for late txns
(#73): the amount baseline is a running mean, so a late txn is compared with a mean that may
include txns after it; and travel compares with the latest trusted location, which can be
after a late txn (hence abs()), so the flag can land on the other txn of the pair.
"""

from __future__ import annotations

import math
from collections.abc import Iterable

# ---- thresholds (each one is a decision in PROGRESS.md) --------------------------------------
VELOCITY_WINDOW_S = 5 * 60          # #68
VELOCITY_MIN_TXNS = 5               # #68, counting this txn

TRAVEL_MIN_KM = 500                 # #69
TRAVEL_MIN_KMH = 900                # #69, about jet cruising speed

SPIKE_MIN_AMOUNT = 100.0            # #70
SPIKE_MIN_RATIO = 5.0               # #70
COLD_START_MIN_TXNS = 5             # #25, #70

PROBE_MAX_AMOUNT = 5.0              # #71: a "small" txn
CT_CARD_WINDOW_S = 10 * 60          # #71
CT_CARD_MIN_PROBES = 2              # #71, counting this txn
CT_CARD_MIN_DECLINES = 1            # #71
CT_MERCHANT_WINDOW_S = 10 * 60      # #71
CT_MERCHANT_MIN_CARDS = 5           # #71, distinct cards with a declined small txn
CASHOUT_WINDOW_S = 60 * 60          # #71

# How long per-txn history is kept: the longest window plus the watermark delay (#64), since a
# txn up to 3 h late must still find the txns before it. Older ones can't matter.
LATE_S = 3 * 60 * 60
KEEP_S = LATE_S + max(VELOCITY_WINDOW_S, CT_CARD_WINDOW_S, CT_MERCHANT_WINDOW_S)

# ---- reason codes + severity (#72) -----------------------------------------------------------
VELOCITY_BURST = "VELOCITY_BURST"
IMPOSSIBLE_TRAVEL = "IMPOSSIBLE_TRAVEL"
AMOUNT_SPIKE = "AMOUNT_SPIKE"
CARD_TESTING_CARD = "CARD_TESTING_CARD"
CARD_TESTING_MERCHANT = "CARD_TESTING_MERCHANT"
CARD_TESTING_CASHOUT = "CARD_TESTING_CASHOUT"
CODES = (VELOCITY_BURST, IMPOSSIBLE_TRAVEL, AMOUNT_SPIKE,
         CARD_TESTING_CARD, CARD_TESTING_MERCHANT, CARD_TESTING_CASHOUT)
MEDIUM = {AMOUNT_SPIKE}   # step-up (precision 0.35, #70); every other code is high


def severity(codes: Iterable[str]) -> str | None:
    """None (no alert) | 'medium' (step-up) | 'high' (block/review). 2+ codes = high (#72)."""
    codes = set(codes)
    if not codes:
        return None
    if len(codes) == 1 and codes <= MEDIUM:
        return "medium"
    return "high"


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def _order(txns: list[dict]) -> list[dict]:
    return sorted(txns, key=lambda t: (t["event_time"], t["txn_id"]))


# ---- per customer ----------------------------------------------------------------------------
def new_customer_state() -> dict:
    return {"cards": {}, "cat": {}, "level": [0.0, 0], "max_ts": 0.0}


def _card(state: dict, card_id: str) -> dict:
    # recent: [event_time, amount, declined, txn_id] for KEEP_S; trusted: [event_time, lat, lon] (#69);
    # probe_at: event_time CARD_TESTING_CARD last fired, for the cash-out rule
    return state["cards"].setdefault(card_id, {"recent": [], "trusted": None, "probe_at": None})


def baseline(state: dict, mcc: str, norms: dict[str, float]) -> float | None:
    """The customer's usual amount in this category (#70); None = nothing to compare with.
    `state` needs "cat" {mcc: [sum, n]} and "level" [sum, n]; features.py shares this."""
    total, n = state["cat"].get(mcc, (0.0, 0))
    if n >= COLD_START_MIN_TXNS:
        return total / n
    norm = norms.get(mcc)
    if norm is None:
        return None
    level_sum, level_n = state["level"]
    if level_n >= COLD_START_MIN_TXNS:
        return norm * level_sum / level_n      # category norm x the customer's spend level
    return norm


def learn_baseline(state: dict, mcc: str, amount: float, norms: dict[str, float]) -> None:
    cat = state["cat"].setdefault(mcc, [0.0, 0])
    cat[0] += amount
    cat[1] += 1
    if norms.get(mcc):
        state["level"][0] += amount / norms[mcc]
        state["level"][1] += 1


def score_customer(state: dict | None, txns: list[dict], norms: dict[str, float]
                   ) -> tuple[dict, dict[str, list[str]]]:
    """Score one customer's new txns. Returns (new state, {txn_id: reason codes}).

    A txn dict needs: txn_id, card_id, mcc, amount, channel, lat, lon, status,
    event_time (epoch seconds). `norms`: category mean amount by mcc (cold start, #70).
    """
    state = state or new_customer_state()
    out: dict[str, list[str]] = {}
    for t in _order(txns):
        ts, amount, declined = t["event_time"], t["amount"], t["status"] == "declined"
        card = _card(state, t["card_id"])
        codes: list[str] = []
        # Defence in depth: dedupe (#65) should already have removed copies, but a txn_id seen
        # again would otherwise count twice (5 copies = a fake burst). Not re-scored: no codes.
        if any(r[3] == t["txn_id"] for r in card["recent"]):
            out[t["txn_id"]] = []
            continue

        card["recent"].append([ts, amount, declined, t["txn_id"]])
        # velocity (#68): txns on this card in the trailing 5 min, this one included
        if sum(ts - VELOCITY_WINDOW_S <= r[0] <= ts for r in card["recent"]) >= VELOCITY_MIN_TXNS:
            codes.append(VELOCITY_BURST)

        # card testing per card (#71): small txns in the trailing 10 min, at least one declined
        if amount <= PROBE_MAX_AMOUNT:
            small = [r for r in card["recent"] if ts - CT_CARD_WINDOW_S <= r[0] <= ts and r[1] <= PROBE_MAX_AMOUNT]
            if len(small) >= CT_CARD_MIN_PROBES and sum(r[2] for r in small) >= CT_CARD_MIN_DECLINES:
                codes.append(CARD_TESTING_CARD)
                card["probe_at"] = ts if card["probe_at"] is None else max(card["probe_at"], ts)
        # cash-out (#71): a bigger txn within 60 min after the probes
        elif card["probe_at"] is not None and 0 <= ts - card["probe_at"] <= CASHOUT_WINDOW_S:
            codes.append(CARD_TESTING_CASHOUT)

        # impossible travel (#69): in-store only, against the last trusted location
        if t["channel"] == "in_store" and t["lat"] is not None and t["lon"] is not None:
            ref = card["trusted"]
            flagged = False
            if ref is not None:
                km = haversine_km(ref[1], ref[2], t["lat"], t["lon"])
                hours = abs(ts - ref[0]) / 3600       # abs: a late txn can be older than the reference
                flagged = km >= TRAVEL_MIN_KM and (hours == 0 or km / hours >= TRAVEL_MIN_KMH)
            if flagged:
                codes.append(IMPOSSIBLE_TRAVEL)
            elif ref is None or ts >= ref[0]:          # a late txn never replaces a newer reference
                card["trusted"] = [ts, t["lat"], t["lon"]]

        # amount spike (#70)
        base = baseline(state, t["mcc"], norms)
        if base and amount >= SPIKE_MIN_AMOUNT and amount / base >= SPIKE_MIN_RATIO:
            codes.append(AMOUNT_SPIKE)
        if not declined:                               # the baseline learns from approved txns only
            learn_baseline(state, t["mcc"], amount, norms)

        state["max_ts"] = max(state["max_ts"], ts)
        out[t["txn_id"]] = codes

    horizon = state["max_ts"] - KEEP_S
    for card in state["cards"].values():
        card["recent"] = [r for r in card["recent"] if r[0] >= horizon]
    return state, out


# ---- per merchant ----------------------------------------------------------------------------
def new_merchant_state() -> dict:
    return {"declines": [], "max_ts": 0.0}   # declines: [event_time, card_id] of declined small txns


def score_merchant(state: dict | None, txns: list[dict]) -> tuple[dict, dict[str, list[str]]]:
    """CARD_TESTING_MERCHANT (#71): >= 5 distinct cards with a declined small txn at this
    merchant in the trailing 10 min. Fires on the merchant's small txns while that holds.
    A txn dict needs: txn_id, card_id, amount, status, event_time (epoch seconds)."""
    state = state or new_merchant_state()
    out: dict[str, list[str]] = {}
    for t in _order(txns):
        ts, small = t["event_time"], t["amount"] <= PROBE_MAX_AMOUNT
        if small and t["status"] == "declined":
            state["declines"].append([ts, t["card_id"]])
        cards = {c for when, c in state["declines"] if ts - CT_MERCHANT_WINDOW_S <= when <= ts}
        out[t["txn_id"]] = [CARD_TESTING_MERCHANT] if small and len(cards) >= CT_MERCHANT_MIN_CARDS else []
        state["max_ts"] = max(state["max_ts"], ts)
    horizon = state["max_ts"] - KEEP_S
    state["declines"] = [d for d in state["declines"] if d[0] >= horizon]
    return state, out
