"""Acceptance checks for the 1.09 generator: normal traffic, fraud patterns, labels."""

import copy
from collections import Counter, defaultdict
from datetime import timedelta

import pytest

from generator.clock import parse_utc
from generator.entities import load_config
from generator.patterns import generate
from generator.traffic import haversine_km
from streaming.schemas import LABEL_FIELDS, PATTERNS, RAW_FIELDS


@pytest.fixture(scope="module")
def cfg():
    return load_config()


@pytest.fixture(scope="module")
def ds(cfg):
    return generate(cfg)


@pytest.fixture(scope="module")
def fraud_by_attack(ds):
    groups = defaultdict(list)
    for e in ds.events:
        if e.attack_id:
            groups[e.attack_id].append(e)
    return {aid: sorted(evs, key=lambda e: e.attack_seq) for aid, evs in groups.items()}


def attacks(ds, fraud_by_attack, pattern, shape=None):
    found = [fraud_by_attack[a.attack_id] for a in ds.attacks
             if a.pattern == pattern and (shape is None or a.shape == shape)]
    assert found, f"no {pattern} {shape or ''} attacks generated"
    return found


def small_cfg(cfg, seed=None, delay_enabled=False):
    c = copy.deepcopy(cfg)
    c["counts"]["customers"] = 200
    c["clock"]["days"] = 6
    c["labels"]["delay_enabled"] = delay_enabled
    if seed is not None:
        c["seed"] = seed
    return c


def gap_s(a, b):
    return (b.event_time - a.event_time).total_seconds()


# ---- leakage + schema --------------------------------------------------------

def test_raw_txn_has_exactly_the_raw_fields(ds):
    for e in ds.events:
        assert tuple(e.txn) == RAW_FIELDS


def test_raw_txn_has_no_fraud_fields(ds):
    forbidden = {"is_fraud", "fraud_pattern", "attack_id", "attack_seq", "kind", "label_time", "send_time"}
    assert not forbidden & set(RAW_FIELDS)


def test_label_has_exactly_the_label_fields(ds):
    assert ds.labels
    for label in ds.labels:
        assert tuple(label) == LABEL_FIELDS
        assert label["fraud_pattern"] in PATTERNS


# ---- integrity ---------------------------------------------------------------

def test_txn_ids_unique(ds):
    ids = [e.txn["txn_id"] for e in ds.events]
    assert len(ids) == len(set(ids))


def test_labels_are_reported_fraud_plus_false_labels(ds):
    """Every fraud txn is labeled unless its attack went unreported; legit txns only via false labels (#116)."""
    reported = {e.txn["txn_id"] for e in ds.events if e.attack_id and e.attack_id not in ds.noise.unreported_attacks}
    label_ids = [label["txn_id"] for label in ds.labels]
    assert len(label_ids) == len(set(label_ids))
    assert set(label_ids) == reported | ds.noise.false_label_txns
    assert not reported & ds.noise.false_label_txns


def test_label_noise_near_config(ds, cfg):
    lc = cfg["labels"]
    assert abs(len(ds.noise.unreported_attacks) / len(ds.attacks) - lc["unreported_attack_share"]) < 0.03
    approved_legit = [e for e in ds.events if not e.attack_id and e.txn["status"] == "approved"]
    assert abs(len(ds.noise.false_label_txns) / len(approved_legit) - lc["false_label_share"]) < 0.0003
    status = {e.txn["txn_id"]: e.txn["status"] for e in ds.events}
    assert all(status[t] == "approved" for t in ds.noise.false_label_txns)   # a decline can't be charged back


def test_false_labels_look_like_real_ones(ds):
    """A false label is a one-txn report, filed only under patterns whose real attacks also come as one txn (#117)."""
    false = [label for label in ds.labels if label["txn_id"] in ds.noise.false_label_txns]
    assert false and all(label["attack_seq"] == 1 and set(label) == set(LABEL_FIELDS) for label in false)
    size = Counter(label["attack_id"] for label in ds.labels)
    real_single = {label["fraud_pattern"] for label in ds.labels
                   if label["txn_id"] not in ds.noise.false_label_txns and size[label["attack_id"]] == 1}
    assert {label["fraud_pattern"] for label in false} <= real_single


def test_attack_seq_is_1_to_n(fraud_by_attack):
    for evs in fraud_by_attack.values():
        assert [e.attack_seq for e in evs] == list(range(1, len(evs) + 1))


def test_references_exist(ds):
    tr = ds.traffic
    card_owner = {c.card_id: c.customer_id for c in tr.world.cards}
    for e in ds.events:
        assert card_owner[e.txn["card_id"]] == e.txn["customer_id"]
        assert e.txn["merchant_id"] in tr.merchants
        assert e.txn["mcc"] == tr.merchants[e.txn["merchant_id"]].mcc


def test_field_values_valid(ds):
    mccs = set(ds.traffic.world.categories)
    for e in ds.events:
        x = e.txn
        assert x["amount"] > 0
        assert x["currency"] == "USD"
        assert x["mcc"] in mccs
        assert x["status"] in ("approved", "declined")
        assert x["channel"] in ("in_store", "online")
        if x["channel"] == "online":
            assert x["lat"] is None and x["lon"] is None
        else:
            assert -90 <= x["lat"] <= 90 and -180 <= x["lon"] <= 180


def test_times_are_iso_utc(ds):
    for e in ds.events:
        assert e.txn["event_time"].endswith("Z")
        assert parse_utc(e.txn["event_time"]) == e.event_time
    for label in ds.labels:
        assert label["label_time"].endswith("Z")


# ---- prevalence + timing -----------------------------------------------------

def test_fraud_share_near_target(ds, cfg):
    share = sum(1 for e in ds.events if e.attack_id) / len(ds.events)
    assert abs(share - cfg["fraud"]["target_share"]) < 0.002


def test_attack_split_near_config(ds, cfg):
    counts = Counter(a.pattern for a in ds.attacks)
    for pattern, want in cfg["fraud"]["split"].items():
        assert abs(counts[pattern] / len(ds.attacks) - want) < 0.1, pattern


def test_no_attacks_during_warmup(ds, cfg):
    warmup_end = ds.traffic.clock.start + timedelta(days=cfg["fraud"]["warmup_days"])
    assert all(e.event_time >= warmup_end for e in ds.events if e.attack_id or e.kind == "travel_anchor")


def test_labels_instant_when_delay_disabled(ds):
    event_time = {e.txn["txn_id"]: e.txn["event_time"] for e in ds.events}
    assert all(label["label_time"] == event_time[label["txn_id"]] for label in ds.labels)


def test_label_delay_when_enabled(cfg):
    small = generate(small_cfg(cfg, delay_enabled=True))
    event_time = {e.txn["txn_id"]: e.event_time for e in small.events}
    assert small.labels
    for label in small.labels:
        delay = parse_utc(label["label_time"]) - event_time[label["txn_id"]]
        assert timedelta(days=1) <= delay <= timedelta(days=30, seconds=1)


# ---- pattern structure -------------------------------------------------------

def test_velocity_burst_structure(ds, fraud_by_attack, cfg):
    c = cfg["fraud"]["velocity_burst"]
    for evs in attacks(ds, fraud_by_attack, "velocity_burst"):
        assert c["txns"]["min"] <= len(evs) <= c["txns"]["max"]
        assert len({e.txn["card_id"] for e in evs}) == 1
        for a, b in zip(evs, evs[1:]):
            assert c["gap_s"]["min"] - 0.01 <= gap_s(a, b) <= c["gap_s"]["max"] + 0.01


def test_impossible_travel_structure(ds, fraud_by_attack, cfg):
    c = cfg["fraud"]["impossible_travel"]
    tr = ds.traffic
    anchors = {(e.txn["card_id"], e.event_time): e for e in ds.events if e.kind == "travel_anchor"}
    speed_kmh = cfg["traffic"]["travel"]["flight_kmh"]
    buffer_h = cfg["traffic"]["travel"]["airport_buffer_h"]
    for evs in attacks(ds, fraud_by_attack, "impossible_travel"):
        first = evs[0]
        anchor = next(a for (card, t), a in anchors.items()
                      if card == first.txn["card_id"] and timedelta(0) < first.event_time - t <= timedelta(minutes=c["gap_min"]["max"]))
        assert anchor.attack_id is None and anchor.txn["channel"] == "in_store"
        assert c["gap_min"]["min"] * 60 - 0.01 <= gap_s(anchor, first) <= c["gap_min"]["max"] * 60 + 0.01
        for e in evs:
            assert e.txn["channel"] == "in_store"
            km = haversine_km(anchor.txn["lat"], anchor.txn["lon"], e.txn["lat"], e.txn["lon"])
            assert km >= c["min_distance_km"] - 20   # city jitter
            # Faster than the legit-travel model allows: physically implausible
            assert gap_s(anchor, e) / 3600 < km / speed_kmh + buffer_h
        assert tr.merchants[first.txn["merchant_id"]].city != tr.customers[first.txn["customer_id"]].home_city


def test_amount_spike_structure(ds, fraud_by_attack, cfg):
    c = cfg["fraud"]["amount_spike"]
    tr = ds.traffic
    for evs in attacks(ds, fraud_by_attack, "amount_spike"):
        assert len(evs) == 1
        x = evs[0].txn
        ratio = x["amount"] / tr.category_mean(x["customer_id"], x["mcc"])
        assert c["mult"]["min"] - 0.01 <= ratio <= c["mult"]["max"] + 0.01
        if x["channel"] == "in_store":   # spikes happen at home: geography must not give them away
            assert tr.merchants[x["merchant_id"]].city == tr.customers[x["customer_id"]].home_city


def test_card_testing_per_card_structure(ds, fraud_by_attack, cfg):
    c = cfg["fraud"]["card_testing"]
    p = c["per_card"]
    tiny = c["probe_amount"]["max"]
    with_cashout = 0
    for evs in attacks(ds, fraud_by_attack, "card_testing", "per_card"):
        assert len({e.txn["card_id"] for e in evs}) == 1
        probes = [e for e in evs if e.txn["amount"] <= tiny and e.txn["mcc"] in c["probe_categories"]]
        cashout = evs[len(probes):]
        assert p["probes"]["min"] <= len(probes) <= p["probes"]["max"]
        assert probes[-1].txn["status"] == "approved"
        assert len(cashout) <= p["cashout_txns"]["max"]
        if cashout:
            with_cashout += 1
            assert gap_s(probes[-1], cashout[0]) >= p["cashout_delay_min"]["min"] * 60 - 0.01
    assert with_cashout > 0


def test_card_testing_per_merchant_structure(ds, fraud_by_attack, cfg):
    c = cfg["fraud"]["card_testing"]
    p = c["per_merchant"]
    for evs in attacks(ds, fraud_by_attack, "card_testing", "per_merchant"):
        assert p["cards"]["min"] <= len(evs) <= p["cards"]["max"]
        assert len({e.txn["card_id"] for e in evs}) == len(evs)      # one probe per card
        assert len({e.txn["merchant_id"] for e in evs}) == 1
        assert gap_s(evs[0], evs[-1]) <= p["window_min"]["max"] * 60 + 0.01
        assert all(e.txn["amount"] <= c["probe_amount"]["max"] for e in evs)


def test_card_testing_declines_heavier_than_legit(ds):
    def decline_rate(evs):
        return sum(e.txn["status"] == "declined" for e in evs) / len(evs)
    testing = {a.attack_id for a in ds.attacks if a.pattern == "card_testing"}
    probes = [e for e in ds.events if e.attack_id in testing]
    legit = [e for e in ds.events if not e.attack_id]
    assert decline_rate(probes) > 5 * decline_rate(legit)


# ---- normal behavior + look-alikes ------------------------------------------

def test_legit_lookalikes_exist(ds):
    kinds = Counter(e.kind for e in ds.events if not e.attack_id)
    for kind in ("splurge", "spree", "travel", "travel_booking", "shared_card", "subscription", "big_buy"):
        assert kinds[kind] > 0, kind


def _too_fast_pairs(evs):
    evs = sorted((e for e in evs if e.txn["channel"] == "in_store"), key=lambda e: e.event_time)
    return sum(1 for a, b in zip(evs, evs[1:])
               if (km := haversine_km(a.txn["lat"], a.txn["lon"], b.txn["lat"], b.txn["lon"])) >= 500
               and km / max(gap_s(a, b) / 3600, 1e-9) > 900)


def test_shared_cards_make_legit_impossible_travel(ds):
    """The second holder's city is far away, so the card really does 'travel' faster than a plane (#116)."""
    by_card = defaultdict(list)
    for e in ds.events:
        if not e.attack_id:
            by_card[e.txn["card_id"]].append(e)
    shared = {e.txn["card_id"] for e in ds.events if e.kind == "shared_card"}
    assert sum(_too_fast_pairs(by_card[c]) for c in shared) > 20


def test_subscription_bursts_look_like_velocity(ds, cfg):
    """Billing day: >= 4 renewals, seconds apart, small, at night, the same merchants and prices every month."""
    c = cfg["traffic"]["subscriptions"]
    by_card_day = defaultdict(list)
    for e in ds.events:
        if e.kind == "subscription":
            by_card_day[(e.txn["card_id"], e.event_time.date(), e.event_time.month)].append(e)
    assert by_card_day
    for evs in by_card_day.values():
        evs.sort(key=lambda e: e.event_time)
        assert c["renewals"]["min"] <= len(evs) <= c["renewals"]["max"]
        assert all(c["gap_s"]["min"] - 0.01 <= gap_s(a, b) <= c["gap_s"]["max"] + 0.01 for a, b in zip(evs, evs[1:]))
        assert all(c["price"]["min"] <= e.txn["amount"] <= c["price"]["max"] for e in evs)
    by_card = defaultdict(set)
    for (card, _, month), evs in by_card_day.items():
        by_card[card].add(frozenset((e.txn["merchant_id"], e.txn["amount"]) for e in evs))
    repeats = [v for v in by_card.values() if len(v) == 1]
    assert repeats, "a billing day that comes twice must repeat the same subscriptions"


def test_big_buys_reach_spike_ratios(ds, cfg):
    tr, c = ds.traffic, cfg["traffic"]["big_buy"]
    ratios = [e.txn["amount"] / tr.category_mean(e.txn["customer_id"], e.txn["mcc"])
              for e in ds.events if e.kind == "big_buy"]
    assert ratios and all(c["mult"]["min"] - 0.01 <= r <= c["mult"]["max"] + 0.01 for r in ratios)


def test_account_takeover_matches_no_rule_shape(ds, fraud_by_attack, cfg):
    """Normal amounts in the victim's categories, hours apart: no velocity, no spike, no probe (#116)."""
    c, tr = cfg["fraud"]["account_takeover"], ds.traffic
    for evs in attacks(ds, fraud_by_attack, "account_takeover"):
        assert c["txns"]["min"] <= len(evs) <= c["txns"]["max"]
        assert len({e.txn["card_id"] for e in evs}) == 1
        assert all(gap_s(a, b) >= c["gap_min"]["min"] * 60 - 1 for a, b in zip(evs, evs[1:]))
        cust = evs[0].txn["customer_id"]
        for e in evs:
            assert e.txn["mcc"] in tr.profiles[cust].category_weights
            ratio = e.txn["amount"] / tr.category_mean(cust, e.txn["mcc"])
            assert c["amount_mult"]["min"] - 0.01 <= ratio <= c["amount_mult"]["max"] + 0.01


def test_legit_decline_rate_near_config(ds, cfg):
    legit = [e for e in ds.events if not e.attack_id]
    rate = sum(e.txn["status"] == "declined" for e in legit) / len(legit)
    assert abs(rate - cfg["traffic"]["decline_rate"]) < 0.005


def test_legit_travel_is_always_plausible(ds):
    """No legit pair of in-store txns >= 300 km apart may imply flying faster than a plane, except shared cards (#116)."""
    by_customer = defaultdict(list)
    shared = {e.txn["card_id"] for e in ds.events if e.kind == "shared_card"}
    for e in ds.events:
        if not e.attack_id and e.txn["channel"] == "in_store" and e.txn["card_id"] not in shared:
            by_customer[e.txn["customer_id"]].append(e)
    checked = 0
    for evs in by_customer.values():
        evs.sort(key=lambda e: e.event_time)
        for a, b in zip(evs, evs[1:]):
            km = haversine_km(a.txn["lat"], a.txn["lon"], b.txn["lat"], b.txn["lon"])
            if km >= 300:
                checked += 1
                assert km / (gap_s(a, b) / 3600) <= 900, (a.txn, b.txn)
    assert checked > 0   # legit trips actually happened


def test_customer_txn_rate_reasonable(ds, cfg):
    days = cfg["clock"]["days"]
    per_customer = Counter(e.txn["customer_id"] for e in ds.events if e.kind == "normal")
    avg = sum(per_customer.values()) / len(ds.traffic.world.customers) / days
    assert cfg["traffic"]["txns_per_day"]["min"] <= avg <= cfg["traffic"]["txns_per_day"]["max"] * 1.3


def test_preferred_merchants_used_most(ds):
    tr = ds.traffic
    hits = total = 0
    for e in ds.events:
        if e.kind != "normal":
            continue
        prefs = tr.profiles[e.txn["customer_id"]].preferred.get((e.txn["mcc"], e.txn["channel"]), ())
        hits += e.txn["merchant_id"] in prefs
        total += 1
    assert hits / total >= 0.6


def test_weekend_busier_than_weekdays(ds):
    per_day = Counter(e.event_time.date() for e in ds.events if e.kind == "normal")
    weekend = [n for d, n in per_day.items() if d.weekday() >= 5]
    weekday = [n for d, n in per_day.items() if d.weekday() < 5]
    assert sum(weekend) / len(weekend) > sum(weekday) / len(weekday)


def test_attacks_lean_to_odd_hours_but_mostly_follow_the_daily_curve(ds):
    """#42: night (00-06 local) is a weak fraud signal, not a giveaway."""
    first = {}
    for e in ds.events:
        if e.attack_id and (e.attack_id not in first or e.attack_seq < first[e.attack_id].attack_seq):
            first[e.attack_id] = e
    legit = [e for e in ds.events if not e.attack_id]

    def night_share(evs):
        return sum(_local_hour(ds, e) < 6 for e in evs) / len(evs)
    assert night_share(legit) < night_share(first.values()) < 0.4


# ---- late + out of order -----------------------------------------------------

def test_late_share_near_config(ds, cfg):
    late = sum(e.send_time > e.event_time for e in ds.events) / len(ds.events)
    assert abs(late - cfg["late"]["share"]) < 0.004


def test_late_independent_of_fraud(ds):
    def late_rate(evs):
        return sum(e.send_time > e.event_time for e in evs) / len(evs)
    fraud = [e for e in ds.events if e.attack_id]
    legit = [e for e in ds.events if not e.attack_id]
    assert abs(late_rate(fraud) - late_rate(legit)) < 0.02


def test_events_sorted_by_send_time(ds):
    sends = [e.send_time for e in ds.events]
    assert sends == sorted(sends)


def test_some_cards_arrive_out_of_order(ds):
    last_seen, out_of_order = {}, 0
    for e in ds.events:   # send order
        card = e.txn["card_id"]
        if card in last_seen and e.event_time < last_seen[card]:
            out_of_order += 1
        last_seen[card] = max(last_seen.get(card, e.event_time), e.event_time)
    assert out_of_order > 0


# ---- anti-shortcut: no single field identifies fraud -------------------------
# Baseline F1 at seed 42, after #42 (attack timing blend). If a generator change pushes one
# of these up a lot, a look-alike broke or a pattern became too easy:
# Re-baselined after #55-#57 (42 days, splurge tail, card weights):
#   declined 0.19 | online 0.05 | late 0.02 | away_from_home 0.09 | night 0.09
#   amount>300 0.05 | amount>1000 0.09 | amount>2000 0.06
#   spike-only, amount / category mean > t: t=5 0.51 | t=6 0.46 | t=8 0.36
#   spike-only, ratio > t AND spike category AND online: t=4 0.46 | t=5 0.53 | t=8 0.31 (#61)

def _local_hour(ds, e):
    tr = ds.traffic
    offset = tr.cities[tr.customers[e.txn["customer_id"]].home_city]["utc_offset"]
    return (e.event_time + timedelta(hours=offset)).hour


def _away(ds):
    tr = ds.traffic
    return lambda e: (e.txn["channel"] == "in_store"
                      and tr.merchants[e.txn["merchant_id"]].city != tr.customers[e.txn["customer_id"]].home_city)


@pytest.mark.parametrize("name", ["declined", "online", "late", "away_from_home", "night",
                                  "amount>300", "amount>1000", "amount>2000"])
def test_shortcut_rule_is_far_from_perfect(ds, name):
    rules = {
        "declined": lambda e: e.txn["status"] == "declined",
        "online": lambda e: e.txn["channel"] == "online",
        "late": lambda e: e.send_time > e.event_time,
        "away_from_home": _away(ds),
        "night": lambda e: _local_hour(ds, e) < 6,
        "amount>300": lambda e: e.txn["amount"] > 300,
        "amount>1000": lambda e: e.txn["amount"] > 1000,
        "amount>2000": lambda e: e.txn["amount"] > 2000,
    }
    rule = rules[name]
    tp = sum(1 for e in ds.events if rule(e) and e.attack_id)
    fp = sum(1 for e in ds.events if rule(e) and not e.attack_id)
    fn = sum(1 for e in ds.events if not rule(e) and e.attack_id)
    f1 = 2 * tp / (2 * tp + fp + fn)
    assert f1 < 0.5, f"{name} alone scores F1={f1:.2f}: the look-alikes are too weak"


@pytest.mark.parametrize("threshold", [5, 6, 8, 10])   # 4 is below the base splurge max, so it proves nothing
def test_spike_ratio_threshold_is_not_a_clean_split(ds, threshold):
    """Legit splurges overlap spikes at every ratio, so no threshold is fraud-only (#55)."""
    tr = ds.traffic
    spike = {l["txn_id"] for l in ds.labels if l["fraud_pattern"] == "amount_spike"}
    hit = [e for e in ds.events
           if e.txn["amount"] / tr.category_mean(e.txn["customer_id"], e.txn["mcc"]) > threshold]
    tp = sum(e.txn["txn_id"] in spike for e in hit)
    fp = sum(1 for e in hit if not e.attack_id)
    assert fp > 0, f"ratio>{threshold} has no legit hits: a fraud-only band"
    f1 = 2 * tp / (2 * tp + fp + len(spike) - tp)
    assert f1 < 0.6, f"ratio>{threshold} alone scores spike F1={f1:.2f}"


@pytest.mark.parametrize("threshold", [4, 5, 6, 8])
def test_spike_combined_rule_is_not_near_perfect(ds, cfg, threshold):
    """Ratio + spike category + online is real signal for a model, but must not be a near-clean split (#61)."""
    tr = ds.traffic
    mccs = set(cfg["fraud"]["amount_spike"]["categories"])
    spike = {l["txn_id"] for l in ds.labels if l["fraud_pattern"] == "amount_spike"}
    hit = [e for e in ds.events
           if e.txn["channel"] == "online" and e.txn["mcc"] in mccs
           and e.txn["amount"] / tr.category_mean(e.txn["customer_id"], e.txn["mcc"]) > threshold]
    tp = sum(e.txn["txn_id"] in spike for e in hit)
    legit_hits = sum(1 for e in hit if not e.attack_id)
    f1 = 2 * tp / (2 * tp + legit_hits + len(spike) - tp)
    assert f1 < 0.7, f"ratio>{threshold} + category + online scores spike F1={f1:.2f}"


def test_splurge_tail_bounds(ds, cfg):
    """Splurges stay within 2x..tail.max, ~tail.share of them above the base max, and the tail reaches the spike max (#55)."""
    s = cfg["traffic"]["splurge"]
    assert s["tail"]["max"] >= cfg["fraud"]["amount_spike"]["mult"]["max"], "a fraud-only ratio band would reopen"
    tr = ds.traffic
    ratios = [e.txn["amount"] / tr.category_mean(e.txn["customer_id"], e.txn["mcc"])
              for e in ds.events if e.kind == "splurge"]
    assert ratios
    assert all(s["mult"]["min"] - 0.01 <= r <= s["tail"]["max"] + 0.01 for r in ratios)
    tail = sum(r > s["mult"]["max"] for r in ratios) / len(ratios)
    assert abs(tail - s["tail"]["share"]) < 0.05, f"tail share {tail:.2f}"


def test_attacked_cards_follow_usage_weights(ds):
    """Fraud lands on a customer's 1st/2nd/3rd card about as often as legit traffic does (#56)."""
    tr = ds.traffic
    def rank(e):
        return next(i for i, c in enumerate(tr.cards_of[e.txn["customer_id"]]) if c.card_id == e.txn["card_id"])
    share = {}
    for name, group in (("legit", [e for e in ds.events if not e.attack_id]),
                        ("fraud", [e for e in ds.events if e.attack_id])):
        c = Counter(rank(e) for e in group)
        share[name] = [c[i] / len(group) for i in range(3)]
    for i in range(3):
        assert abs(share["fraud"][i] - share["legit"][i]) < 0.08, f"card rank {i + 1}: {share}"


# ---- reproducibility ---------------------------------------------------------

def test_same_seed_same_dataset(cfg):
    a, b = generate(small_cfg(cfg)), generate(small_cfg(cfg))
    assert [e.txn for e in a.events] == [e.txn for e in b.events]
    assert a.labels == b.labels


def test_different_seed_different_dataset(cfg):
    a, b = generate(small_cfg(cfg)), generate(small_cfg(cfg, seed=cfg["seed"] + 1))
    assert [e.txn for e in a.events] != [e.txn for e in b.events]
