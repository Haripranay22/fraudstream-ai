"""2.05 rule logic in plain Python: no Spark, so it is unit-tested on the host (tests/test_rules_core.py).

streaming/rules.py wraps these functions in Spark's stateful streaming (applyInPandasWithState).
Thresholds, reason codes and actions are the owner's draft spec (#74-#78); 2.08 re-tunes them against #62.

Time is event time in epoch seconds (float). Amounts are floats here (Decimal stays in Spark).
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field

RULES_VERSION = "rules-v1"   # written on every scored txn: which rule set made the decision (audit)
STATE_VERSION = 1            # stored in each key's state JSON; a RuleConfig/RULES_VERSION change does NOT rewrite old state
HALF_EARTH_KM = 20_000       # the farthest two points on Earth are ~20,000 km apart

# Actions, weakest to strongest (#62). A txn's action = the strongest action of the rules it hit.
ALLOW, REVIEW, STEP_UP, DECLINE = "allow", "review", "step_up", "decline"
ACTION_RANK = {ALLOW: 0, REVIEW: 1, STEP_UP: 2, DECLINE: 3}

# Reason codes (CLAUDE.md: every rule emits one). Names carry the v1 thresholds: rename them if RuleConfig changes.
VEL_5_IN_10M = "VEL_5_IN_10M"
IMPOSSIBLE_TRAVEL = "IMPOSSIBLE_TRAVEL"
AMOUNT_5X_NORM = "AMOUNT_5X_NORM"
CARD_TEST_PROBE = "CARD_TEST_PROBE"
CARD_TEST_FOLLOWUP = "CARD_TEST_FOLLOWUP"
CARD_TEST_MERCHANT = "CARD_TEST_MERCHANT"


@dataclass(frozen=True)
class RuleConfig:
    # Velocity (#74): N txns on one card within the window, this txn included
    velocity_count: int = 5
    velocity_window_s: float = 600
    # Impossible travel (#75): two in-store txns this far apart, faster than a plane
    travel_min_km: float = 500
    travel_max_kmh: float = 900
    # Amount spike (#76): amount / baseline mean; baseline = customer's category mean after N txns, else population
    spike_ratio: float = 5.0
    spike_min_history: int = 5
    # Card testing per card (#77): small txns in a window, at least one declined (decline); then the card is
    # flagged: its later txns get a step-up for tested_flag_s
    probe_max_amount: float = 5.0
    probe_count: int = 3
    probe_window_s: float = 600
    probe_min_declines: int = 1
    tested_flag_s: float = 24 * 3600
    # Card testing per merchant (#78): distinct cards paying small amounts at one merchant
    merchant_cards: int = 8
    merchant_window_s: float = 900
    merchant_min_decline_share: float = 0.5
    # How long recent txns stay in state (must exceed the windows + the 10-min watermark)
    recent_keep_s: float = 3600
    # Hard cap on txns kept per card / probes per merchant: bounds state and the window scans for a hot key
    max_state_txns: int = 500


DEFAULT = RuleConfig()


def strongest(actions: list[str]) -> str:
    return max(actions, key=ACTION_RANK.__getitem__, default=ALLOW)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


# ---- amount spike (stateless: the baseline comes from the nightly profile table, #74 option B) -------------

def amount_spike(amount: float, channel: str, cust_mean: float | None, cust_count: int | None,
                 pop_mean: float | None, cfg: RuleConfig = DEFAULT) -> tuple[float | None, float | None, list[tuple[str, str]]]:
    """(baseline, ratio, [(reason, action)]). No baseline (first day of data) -> no decision."""
    use_customer = cust_mean is not None and (cust_count or 0) >= cfg.spike_min_history
    baseline = cust_mean if use_customer else pop_mean
    if not baseline:
        return None, None, []
    ratio = amount / baseline
    if ratio < cfg.spike_ratio:
        return baseline, ratio, []
    return baseline, ratio, [(AMOUNT_5X_NORM, STEP_UP if channel == "online" else REVIEW)]


# ---- per card: velocity, impossible travel, card testing ---------------------------------------------------

@dataclass
class CardState:
    recent: list[dict] = field(default_factory=list)   # this card's txns from the last recent_keep_s
    last_instore: dict | None = None                    # latest in-store txn by event time, kept beyond `recent`
    tested_from: float | None = None                    # card-testing flag (#77): from the probe hit ...
    tested_until: float | None = None                   # ... until 24 h later

    def to_json(self) -> str:
        return json.dumps({"v": STATE_VERSION, "recent": self.recent, "last_instore": self.last_instore,
                           "tested_from": self.tested_from, "tested_until": self.tested_until})

    @classmethod
    def from_json(cls, s: str | None) -> CardState:
        d = json.loads(s) if s else {}   # .get: a field added later reads as its default after a restart
        return cls(recent=d.get("recent", []), last_instore=d.get("last_instore"),
                   tested_from=d.get("tested_from"), tested_until=d.get("tested_until"))


def _mini(e: dict) -> dict:
    return {k: e[k] for k in ("txn_id", "t", "amount", "status", "channel", "lat", "lon")}


def card_step(state: CardState, events: list[dict], cfg: RuleConfig = DEFAULT) -> list[dict]:
    """Score one card's new txns (any order; processed by event time). Updates `state` in place.
    Each event: txn_id, t, amount, status, channel, lat, lon. Returns one dict of features + hits per event.
    Windows are trailing on event time and include the txn itself; txns seen earlier but later in event time
    (out of order) never count for an earlier txn."""
    out = []
    for e in sorted(events, key=lambda x: (x["t"], x["txn_id"])):
        t = e["t"]
        state.recent.append(_mini(e))
        hits: list[tuple[str, str]] = []

        in_window = [x for x in state.recent if t - cfg.velocity_window_s <= x["t"] <= t]
        if len(in_window) >= cfg.velocity_count:
            hits.append((VEL_5_IN_10M, STEP_UP))

        # previous in-store txn before this one (state.recent covers late arrivals, last_instore older ones)
        dist = gap = speed = None
        if e["channel"] == "in_store" and e["lat"] is not None:
            earlier = [x for x in state.recent if x["channel"] == "in_store" and x["t"] <= t and x["txn_id"] != e["txn_id"]]
            if state.last_instore and state.last_instore["t"] <= t and state.last_instore["txn_id"] != e["txn_id"]:
                earlier.append(state.last_instore)
            if earlier:
                prev = max(earlier, key=lambda x: x["t"])
                dist = haversine_km(prev["lat"], prev["lon"], e["lat"], e["lon"])
                gap = t - prev["t"]
                speed = dist / (gap / 3600) if gap > 0 else math.inf
                if dist >= cfg.travel_min_km and speed > cfg.travel_max_kmh:
                    hits.append((IMPOSSIBLE_TRAVEL, DECLINE))
            if not state.last_instore or t >= state.last_instore["t"]:
                state.last_instore = _mini(e)

        probes = [x for x in state.recent
                  if t - cfg.probe_window_s <= x["t"] <= t and x["amount"] <= cfg.probe_max_amount]
        declines = sum(x["status"] == "declined" for x in probes)
        if e["amount"] <= cfg.probe_max_amount and len(probes) >= cfg.probe_count and declines >= cfg.probe_min_declines:
            hits.append((CARD_TEST_PROBE, DECLINE))
            state.tested_from = t if state.tested_from is None else min(state.tested_from, t)
            state.tested_until = max(state.tested_until or 0, t + cfg.tested_flag_s)
        elif state.tested_until and state.tested_from < t <= state.tested_until:   # never before the probe (out of order)
            hits.append((CARD_TEST_FOLLOWUP, STEP_UP))   # #77: decline failed #62 (precision 0.21)

        out.append({"txn_id": e["txn_id"], "card_txns_10m": len(in_window), "card_probes_10m": len(probes),
                    "card_probe_declines_10m": declines, "travel_km": dist, "travel_gap_s": gap,
                    "travel_kmh": None if speed == math.inf else speed, "hits": hits})

    newest = max(x["t"] for x in state.recent) if state.recent else 0
    state.recent = [x for x in state.recent if x["t"] >= newest - cfg.recent_keep_s][-cfg.max_state_txns:]
    return out


def card_state_ttl_s(cfg: RuleConfig = DEFAULT) -> float:
    """Drop a card's state after this much event time without txns. Past 25 h even the fastest possible
    'impossible' trip (half the Earth, ~20,000 km at 900 km/h = 22 h) is possible, and the testing flag has expired."""
    return max(cfg.tested_flag_s, HALF_EARTH_KM / cfg.travel_max_kmh * 3600) + cfg.recent_keep_s


# ---- per merchant: many cards probing one merchant (#78) ----------------------------------------------------

@dataclass
class MerchantState:
    probes: list[dict] = field(default_factory=list)   # small txns (card_id, t, status) in the last window
    alerted_until: float | None = None                  # one alert per merchant per window

    def to_json(self) -> str:
        return json.dumps({"v": STATE_VERSION, "probes": self.probes, "alerted_until": self.alerted_until})

    @classmethod
    def from_json(cls, s: str | None) -> MerchantState:
        d = json.loads(s) if s else {}
        return cls(probes=d.get("probes", []), alerted_until=d.get("alerted_until"))


def merchant_keep_s(cfg: RuleConfig = DEFAULT) -> float:
    """Merchant probes stay this long (event time) after the newest one: the window + late-arrival margin."""
    return cfg.merchant_window_s + cfg.recent_keep_s


def merchant_step(merchant_id: str, state: MerchantState, events: list[dict], cfg: RuleConfig = DEFAULT) -> list[dict]:
    """Probe-sized txns at one merchant (amount <= probe_max_amount) -> merchant alerts. Updates `state`."""
    alerts = []
    for e in sorted(events, key=lambda x: (x["t"], x["txn_id"])):
        t = e["t"]
        state.probes.append({"txn_id": e["txn_id"], "card_id": e["card_id"], "t": t, "status": e["status"]})
        window = [x for x in state.probes if t - cfg.merchant_window_s <= x["t"] <= t]
        cards = sorted({x["card_id"] for x in window})
        decline_share = sum(x["status"] == "declined" for x in window) / len(window)
        if (len(cards) >= cfg.merchant_cards and decline_share >= cfg.merchant_min_decline_share
                and not (state.alerted_until and t <= state.alerted_until)):
            alerts.append({"merchant_id": merchant_id, "t": t, "trigger_txn_id": e["txn_id"],
                           "distinct_cards": len(cards), "decline_share": decline_share,
                           "card_ids": cards, "reason": CARD_TEST_MERCHANT, "action": REVIEW})
            state.alerted_until = t + cfg.merchant_window_s
    newest = max((x["t"] for x in state.probes), default=0)
    state.probes = [x for x in state.probes if x["t"] >= newest - merchant_keep_s(cfg)][-cfg.max_state_txns:]
    return alerts
