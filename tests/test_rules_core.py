"""2.05 rule logic (pure Python, no Spark)."""

from __future__ import annotations

import pytest

from streaming.rules_core import (AMOUNT_5X_NORM, CARD_TEST_FOLLOWUP, CARD_TEST_MERCHANT, CARD_TEST_PROBE, DECLINE,
                                  IMPOSSIBLE_TRAVEL, REVIEW, STEP_UP, VEL_5_IN_10M, CardState, MerchantState,
                                  amount_spike, card_state_ttl_s, card_step, haversine_km, merchant_step, strongest)

NY = (40.71, -74.01)
LA = (34.05, -118.24)     # ~3,940 km from NY
NEWARK = (40.74, -74.17)  # ~14 km from NY


def ev(txn_id, t, amount=50.0, status="approved", channel="in_store", loc=NY, card_id="c1"):
    lat, lon = loc if channel == "in_store" else (None, None)
    return {"txn_id": txn_id, "card_id": card_id, "t": float(t), "amount": amount, "status": status,
            "channel": channel, "lat": lat, "lon": lon}


def codes(result):
    return [r for r, _ in result["hits"]]


# ---- velocity -----------------------------------------------------------------

def test_velocity_fires_on_the_5th_txn_within_10_min():
    out = card_step(CardState(), [ev(f"t{i}", i * 60, channel="online") for i in range(5)])
    assert [VEL_5_IN_10M in codes(r) for r in out] == [False] * 4 + [True]
    assert out[-1]["card_txns_10m"] == 5 and out[-1]["hits"] == [(VEL_5_IN_10M, STEP_UP)]


def test_velocity_window_is_trailing_and_inclusive():
    out = card_step(CardState(), [ev(f"t{i}", i * 150, channel="online") for i in range(5)])   # 0..600 s
    assert VEL_5_IN_10M in codes(out[-1])
    out = card_step(CardState(), [ev(f"t{i}", i * 151, channel="online") for i in range(5)])   # 0..604 s
    assert VEL_5_IN_10M not in codes(out[-1])


def test_velocity_counts_across_micro_batches_through_state():
    s = CardState()
    card_step(s, [ev(f"t{i}", i * 60, channel="online") for i in range(3)])
    out = card_step(s, [ev("t3", 200, channel="online"), ev("t4", 240, channel="online")])
    assert VEL_5_IN_10M in codes(out[-1])


def test_out_of_order_txn_only_counts_txns_before_it():
    s = CardState()
    card_step(s, [ev(f"t{i}", 300 + i * 10, channel="online") for i in range(4)])   # 300..330
    late = card_step(s, [ev("late", 100, channel="online")])[0]                     # arrives last, happened first
    assert late["card_txns_10m"] == 1


# ---- impossible travel ---------------------------------------------------------

def test_impossible_travel_fires_on_the_far_txn():
    out = card_step(CardState(), [ev("home", 0), ev("far", 3600, loc=LA)])          # 3,940 km in 1 h
    assert codes(out[0]) == [] and out[1]["hits"] == [(IMPOSSIBLE_TRAVEL, DECLINE)]
    assert out[1]["travel_km"] == pytest.approx(3940, rel=0.02) and out[1]["travel_kmh"] > 900


def test_a_real_flight_is_not_impossible():
    out = card_step(CardState(), [ev("home", 0), ev("far", 8 * 3600, loc=LA)])      # ~490 km/h
    assert IMPOSSIBLE_TRAVEL not in codes(out[1])


def test_short_hop_is_never_impossible_even_if_fast():
    out = card_step(CardState(), [ev("a", 0), ev("b", 30, loc=NEWARK)])              # 14 km in 30 s = 1,700 km/h
    assert IMPOSSIBLE_TRAVEL not in codes(out[1])


def test_online_txns_are_ignored_for_travel():
    out = card_step(CardState(), [ev("home", 0), ev("web", 60, channel="online"), ev("far", 3600, loc=LA)])
    assert out[2]["travel_gap_s"] == 3600


def test_last_instore_survives_after_recent_is_trimmed():
    s = CardState()
    card_step(s, [ev("home", 0)])
    card_step(s, [ev("web", 2 * 3600, channel="online")])                           # trims `recent`
    out = card_step(s, [ev("far", 2 * 3600 + 60, loc=LA)])                          # 3,940 km in ~2 h
    assert out[0]["hits"] == [(IMPOSSIBLE_TRAVEL, DECLINE)]


def test_same_time_far_apart_is_impossible():
    out = card_step(CardState(), [ev("a", 0), ev("b", 0, loc=LA)])
    assert IMPOSSIBLE_TRAVEL in codes(out[1])


# ---- card testing per card -----------------------------------------------------

def test_third_small_txn_with_a_decline_fires_and_flags_the_card():
    probes = [ev("p1", 0, 1.0, "declined", "online"), ev("p2", 60, 2.0, "approved", "online"),
              ev("p3", 120, 0.5, "approved", "online")]
    out = card_step(s := CardState(), probes)
    assert [codes(r) for r in out] == [[], [], [CARD_TEST_PROBE]]
    cashout = card_step(s, [ev("cash", 1800, 900.0, channel="online")])[0]           # 30 min later
    assert cashout["hits"] == [(CARD_TEST_FOLLOWUP, STEP_UP)]
    after_flag = card_step(s, [ev("later", 120 + 24 * 3600 + 1, 40.0, channel="online")])[0]
    assert CARD_TEST_FOLLOWUP not in codes(after_flag)


def test_small_txns_without_a_decline_are_not_card_testing():
    out = card_step(CardState(), [ev(f"p{i}", i * 60, 3.0, channel="online") for i in range(4)])
    assert all(CARD_TEST_PROBE not in codes(r) for r in out)


def test_a_big_txn_does_not_count_as_a_probe():
    out = card_step(CardState(), [ev("p1", 0, 1.0, "declined", "online"), ev("p2", 60, 2.0, channel="online"),
                                  ev("big", 120, 80.0, channel="online")])
    assert CARD_TEST_PROBE not in codes(out[2])


# ---- amount spike --------------------------------------------------------------

def test_spike_uses_the_customer_mean_after_enough_history():
    baseline, ratio, hits = amount_spike(500.0, "online", cust_mean=80.0, cust_count=5, pop_mean=200.0)
    assert baseline == 80.0 and ratio == pytest.approx(6.25) and hits == [(AMOUNT_5X_NORM, STEP_UP)]


def test_spike_falls_back_to_the_population_mean_in_cold_start():
    baseline, _, hits = amount_spike(500.0, "in_store", cust_mean=80.0, cust_count=4, pop_mean=200.0)
    assert baseline == 200.0 and hits == []
    _, _, hits = amount_spike(1000.0, "in_store", cust_mean=None, cust_count=None, pop_mean=200.0)
    assert hits == [(AMOUNT_5X_NORM, REVIEW)]                                        # in-store: no step-up


def test_no_baseline_no_decision():
    assert amount_spike(9999.0, "online", None, None, None) == (None, None, [])


def test_spike_threshold_is_inclusive():
    assert amount_spike(400.0, "online", 80.0, 10, None)[2] == [(AMOUNT_5X_NORM, STEP_UP)]


# ---- card testing per merchant ---------------------------------------------------

def merchant_probe(i, t, status):
    return {"txn_id": f"m{i}", "card_id": f"card{i}", "t": float(t), "status": status}


def test_merchant_alert_on_the_8th_distinct_card_with_mostly_declines():
    events = [merchant_probe(i, i * 60, "declined" if i % 3 else "approved") for i in range(10)]
    alerts = merchant_step("merch1", MerchantState(), events)
    assert len(alerts) == 1                                       # one alert per window, not one per probe
    a = alerts[0]
    assert a["trigger_txn_id"] == "m7" and a["distinct_cards"] == 8 and a["reason"] == CARD_TEST_MERCHANT
    assert a["decline_share"] >= 0.5 and a["action"] == REVIEW


def test_merchant_mostly_approved_small_txns_do_not_alert():
    events = [merchant_probe(i, i * 60, "approved") for i in range(12)]
    assert merchant_step("merch1", MerchantState(), events) == []


def test_merchant_cards_spread_over_more_than_15_min_do_not_alert():
    events = [merchant_probe(i, i * 150, "declined") for i in range(10)]           # 8 cards span 17.5 min
    assert merchant_step("merch1", MerchantState(), events) == []


# ---- plumbing ------------------------------------------------------------------

def test_strongest_action_wins():
    assert strongest([REVIEW, DECLINE, STEP_UP]) == DECLINE and strongest([]) == "allow"


def test_state_round_trips_through_json():
    s = CardState()
    card_step(s, [ev("a", 0), ev("p", 10, 1.0, "declined", "online")])
    assert CardState.from_json(s.to_json()) == s
    m = MerchantState()
    merchant_step("m", m, [merchant_probe(1, 0, "declined")])
    assert MerchantState.from_json(m.to_json()) == m


def test_card_state_ttl_covers_the_longest_possible_trip_and_the_flag():
    assert card_state_ttl_s() >= 24 * 3600 and card_state_ttl_s() >= 20_000 / 900 * 3600


# ---- review additions (2.05 pre-commit) -------------------------------------------

def test_declined_txns_count_toward_velocity():
    out = card_step(CardState(), [ev(f"t{i}", i * 60, status="declined", channel="online") for i in range(5)])
    assert VEL_5_IN_10M in codes(out[-1])


def test_late_txn_from_before_the_probe_is_not_a_followup():
    s = CardState()
    card_step(s, [ev("p1", 1000, 1.0, "declined", "online"), ev("p2", 1060, 1.0, channel="online"),
                  ev("p3", 1120, 1.0, channel="online")])
    late = card_step(s, [ev("late", 500, 40.0, channel="online")])[0]       # happened before the probes
    assert CARD_TEST_FOLLOWUP not in codes(late)


def test_probe_at_exactly_the_max_amount_counts():
    out = card_step(CardState(), [ev("p1", 0, 5.0, "declined", "online"), ev("p2", 60, 5.0, channel="online"),
                                  ev("p3", 120, 5.0, channel="online")])
    assert CARD_TEST_PROBE in codes(out[-1])


def test_a_second_probe_hit_extends_the_flag():
    s = CardState()
    probes = lambda t0: [ev(f"p{t0}{i}", t0 + i * 60, 1.0, "declined", "online") for i in range(3)]  # noqa: E731
    card_step(s, probes(0))
    card_step(s, probes(3600))
    out = card_step(s, [ev("cash", 3600 + 24 * 3600, 90.0, channel="online")])[0]   # > 24 h after the 1st hit only
    assert CARD_TEST_FOLLOWUP in codes(out)


def test_travel_boundaries():
    # exactly 500 km is enough; exactly 900 km/h is not "faster than a plane"
    far = haversine_km(*NY, *LA)
    gap = far / 900 * 3600
    out = card_step(CardState(), [ev("home", 0), ev("far", gap, loc=LA)])
    assert IMPOSSIBLE_TRAVEL not in codes(out[1])
    out = card_step(CardState(), [ev("home", 0), ev("far", gap - 60, loc=LA)])
    assert IMPOSSIBLE_TRAVEL in codes(out[1])


def test_late_txn_uses_the_in_store_txn_before_it_not_after():
    s = CardState()
    card_step(s, [ev("home1", 0), ev("home2", 600)])                        # both NY
    late = card_step(s, [ev("late_la", 300, loc=LA)])[0]                     # LA at 5 min, arrives last (within the watermark)
    assert late["travel_gap_s"] == 300 and IMPOSSIBLE_TRAVEL in codes(late)
    assert s.last_instore["txn_id"] == "home2"                               # an older txn never overwrites it


def test_merchant_decline_share_boundary_and_distinct_cards():
    half = [merchant_probe(i, i * 60, "declined" if i % 2 else "approved") for i in range(8)]   # exactly 50%
    assert len(merchant_step("m", MerchantState(), half)) == 1
    one_card = [{"txn_id": f"x{i}", "card_id": "same", "t": float(i * 30), "status": "declined"} for i in range(20)]
    assert merchant_step("m", MerchantState(), one_card) == []               # many probes, one card: per-card rule's job


def test_merchant_alerts_again_after_the_cooldown():
    st = MerchantState()
    first = [merchant_probe(i, i * 60, "declined") for i in range(8)]       # alert at t=420, cooldown to 1320
    assert len(merchant_step("m", st, first)) == 1
    again = [{"txn_id": f"y{i}", "card_id": f"other{i}", "t": float(1321 + i), "status": "declined"} for i in range(8)]
    assert len(merchant_step("m", st, again)) == 1


def test_state_json_tolerates_missing_fields():
    assert CardState.from_json('{"recent": []}') == CardState()
    assert MerchantState.from_json('{"v": 1}') == MerchantState()


def test_state_cap_bounds_a_hot_card():
    from dataclasses import replace

    from streaming.rules_core import DEFAULT
    cfg = replace(DEFAULT, max_state_txns=50)
    s = CardState()
    for i in range(10):
        card_step(s, [ev(f"t{i}_{j}", i * 10 + j * 0.1, channel="online") for j in range(20)], cfg)
    assert len(s.recent) == 50
