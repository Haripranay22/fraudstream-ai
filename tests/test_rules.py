"""streaming/rules.py: each rule fires at its threshold and not below (#68-#72). Pure Python."""

import copy
import json

import pytest

from streaming import rules

T0 = 1_788_000_000.0          # an epoch second; only differences matter
NYC = (40.71, -74.01)
LA = (34.05, -118.24)         # ~3,940 km from NYC
NEWARK = (40.73, -74.17)      # ~14 km from NYC
NORMS = {"5411": 60.0, "5732": 800.0, "5815": 10.0}

_n = iter(range(10**9))


def txn(t, *, card="card_1", amount=20.0, mcc="5411", status="approved", where=None, merchant="m1"):
    lat, lon = where if where else (None, None)
    return {"txn_id": f"t{next(_n)}", "card_id": card, "customer_id": "c1", "merchant_id": merchant,
            "mcc": mcc, "amount": amount, "channel": "in_store" if where else "online",
            "lat": lat, "lon": lon, "status": status, "event_time": T0 + t}


def run(txns, state=None, one_by_one=True):
    """Score txns (one call each, like the replay, or all in one call, like a micro-batch)."""
    out = {}
    batches = [[t] for t in txns] if one_by_one else [txns]
    for b in batches:
        state, codes = rules.score_customer(state, b, NORMS)
        out.update(codes)
    return state, [out[t["txn_id"]] for t in txns]


def after(state, t):
    """Codes for one txn scored on a copy of `state` (so candidates don't teach each other)."""
    _, codes = rules.score_customer(copy.deepcopy(state), [t], NORMS)
    return codes[t["txn_id"]]


# ---- velocity (#68) --------------------------------------------------------------------------
def test_velocity_fires_on_the_5th_txn_within_5_min():
    _, codes = run([txn(i * 60) for i in range(6)])          # 0,1,...,5 min
    assert [rules.VELOCITY_BURST in c for c in codes] == [False] * 4 + [True, True]


def test_velocity_window_edge_is_inclusive_at_exactly_5_min():
    _, codes = run([txn(0), txn(100), txn(200), txn(250), txn(300)])
    assert rules.VELOCITY_BURST in codes[-1]


def test_velocity_ignores_txns_older_than_5_min():
    _, codes = run([txn(0), txn(100), txn(200), txn(250), txn(301)])
    assert rules.VELOCITY_BURST not in codes[-1]


def test_velocity_counts_per_card_not_per_customer():
    _, codes = run([txn(i * 30, card=f"card_{i % 2}") for i in range(8)])   # 4 per card
    assert not any(rules.VELOCITY_BURST in c for c in codes)


def test_a_late_txn_counts_the_txns_before_it_but_never_after_it():
    state, _ = run([txn(0), txn(60), txn(120), txn(600)])
    _, late = run([txn(180)], state)          # arrives last, happened at 3 min: 4 in its window
    assert late == [[]]
    _, late = run([txn(170), txn(190)], state)  # two late ones: the 2nd sees 5
    assert late == [[], [rules.VELOCITY_BURST]]


# ---- impossible travel (#69) -----------------------------------------------------------------
def test_travel_fires_when_far_and_too_fast():
    _, codes = run([txn(0, where=NYC), txn(3600, where=LA)])   # 3,940 km in 1 h
    assert codes == [[], [rules.IMPOSSIBLE_TRAVEL]]


def test_travel_allows_a_plausible_flight():
    _, codes = run([txn(0, where=NYC), txn(6 * 3600, where=LA)])   # ~660 km/h
    assert codes == [[], []]


def test_travel_ignores_short_hops_even_at_absurd_speed():
    _, codes = run([txn(0, where=NYC), txn(30, where=NEWARK)])   # 14 km in 30 s
    assert codes == [[], []]


def test_travel_compares_with_the_last_trusted_location_no_bounce_back():
    # home, fraud far away, 2nd fraud in the same far city, then the real cardholder at home
    _, codes = run([txn(0, where=NYC), txn(1800, where=LA), txn(2400, where=LA), txn(3000, where=NYC)])
    assert codes == [[], [rules.IMPOSSIBLE_TRAVEL], [rules.IMPOSSIBLE_TRAVEL], []]


def test_travel_skips_online_txns():
    _, codes = run([txn(0, where=NYC), txn(60), txn(120, where=NYC)])
    assert codes == [[], [], []]


def test_a_late_txn_never_replaces_a_newer_trusted_location():
    state, _ = run([txn(10_000, where=NYC)])
    run([txn(0, where=NEWARK)], state)                # late, near: not flagged, but older
    assert state["cards"]["card_1"]["trusted"][0] == T0 + 10_000


# ---- amount spike (#70) ----------------------------------------------------------------------
def test_amount_cold_start_uses_the_category_norm():
    _, codes = run([txn(0, amount=299.0), txn(60, amount=300.0)])   # norm 60: 4.98x, 5.0x
    assert codes == [[], [rules.AMOUNT_SPIKE]]


def test_amount_floor_100_dollars():
    _, codes = run([txn(0, mcc="5815", amount=99.0)])   # 9.9x the $10 norm, but under $100
    assert codes == [[]]


def test_amount_scales_the_norm_by_the_customers_spend_level_during_cold_start():
    # 5 grocery txns at 2x the norm -> level 2.0; electronics baseline = 800 x 2 = 1,600
    state, _ = run([txn(i * 3600, amount=120.0) for i in range(5)])
    assert after(state, txn(10 * 3600, mcc="5732", amount=4500.0)) == []          # 2.8x of 1,600
    assert after(state, txn(10 * 3600, mcc="5732", amount=8000.0)) == [rules.AMOUNT_SPIKE]   # 5.0x


def test_amount_uses_own_category_mean_after_5_approved_txns():
    state, _ = run([txn(i * 3600, amount=200.0) for i in range(5)])   # own mean 200, norm 60
    assert after(state, txn(10 * 3600, amount=900.0)) == []                       # 4.5x
    assert after(state, txn(10 * 3600, amount=1000.0)) == [rules.AMOUNT_SPIKE]    # 5.0x


def test_declined_txns_do_not_teach_the_baseline():
    state, _ = run([txn(i * 3600, amount=1.0, status="declined") for i in range(10)])
    assert state["cat"] == {} and state["level"] == [0.0, 0]


# ---- card testing (#71) ----------------------------------------------------------------------
def test_card_testing_needs_two_small_txns_and_a_decline():
    _, codes = run([txn(0, amount=1.0, mcc="5815", status="declined"), txn(60, amount=2.0, mcc="5815")])
    assert codes == [[], [rules.CARD_TESTING_CARD]]


def test_small_txns_without_a_decline_are_not_card_testing():
    _, codes = run([txn(i * 60, amount=2.0, mcc="5815") for i in range(4)])
    assert not any(rules.CARD_TESTING_CARD in c for c in codes)


def test_cashout_within_60_min_after_probes():
    probes = [txn(0, amount=1.0, mcc="5815", status="declined"), txn(60, amount=1.0, mcc="5815")]
    _, codes = run(probes + [txn(60 + 3600, amount=500.0, mcc="5732"), txn(60 + 3601, amount=500.0, mcc="5732")])
    assert codes == [[], [rules.CARD_TESTING_CARD], [rules.CARD_TESTING_CASHOUT], []]


def test_merchant_rule_needs_5_distinct_cards_with_small_declines():
    probes = [txn(i * 60, card=f"card_{i}", amount=1.0, status="declined") for i in range(4)]
    probes += [txn(240, card="card_0", amount=1.0, status="declined")]    # same card again: still 4
    probes += [txn(300, card="card_9", amount=1.0, status="declined")]    # 5th distinct card
    state, out = None, []
    for t in probes:
        state, codes = rules.score_merchant(state, [t])
        out.append(codes[t["txn_id"]])
    assert out == [[]] * 5 + [[rules.CARD_TESTING_MERCHANT]]


def test_merchant_rule_skips_big_txns():
    state = None
    for i in range(5):
        state, _ = rules.score_merchant(state, [txn(i, card=f"c{i}", amount=1.0, status="declined")])
    big = txn(10, amount=50.0)
    _, codes = rules.score_merchant(state, [big])
    assert codes[big["txn_id"]] == []


# ---- severity, state -------------------------------------------------------------------------
@pytest.mark.parametrize("codes, level", [
    ([], None), ([rules.AMOUNT_SPIKE], "medium"), ([rules.VELOCITY_BURST], "high"),
    ([rules.AMOUNT_SPIKE, rules.IMPOSSIBLE_TRAVEL], "high"), ([rules.AMOUNT_SPIKE, rules.AMOUNT_SPIKE], "medium")])
def test_severity(codes, level):
    assert rules.severity(codes) == level


def test_one_micro_batch_scores_like_event_time_order():
    txns = [txn(i * 60) for i in range(5)]
    shuffled = txns[::-1]                                   # arrives in reverse inside one batch
    _, codes = run(shuffled, one_by_one=False)
    assert codes == [[rules.VELOCITY_BURST], [], [], [], []]   # only txns[4], the 5th in event time


def test_state_is_json_and_drops_old_history():
    state, _ = run([txn(0, where=NYC), txn(rules.KEEP_S + 10)])
    assert json.loads(json.dumps(state)) == state
    assert len(state["cards"]["card_1"]["recent"]) == 1
    assert state["cards"]["card_1"]["trusted"] is not None   # trusted location is kept


# ---- boundaries the decisions name (#69-#71) -------------------------------------------------
@pytest.mark.parametrize("gap, fires", [(600, True), (601, False)])
def test_card_testing_window_is_10_min_inclusive(gap, fires):
    _, codes = run([txn(0, amount=1.0, status="declined"), txn(gap, amount=1.0)])
    assert (rules.CARD_TESTING_CARD in codes[1]) is fires


@pytest.mark.parametrize("amount, fires", [(5.0, True), (5.01, False)])
def test_probe_amount_is_at_most_5_dollars(amount, fires):
    _, codes = run([txn(0, amount=1.0, status="declined"), txn(60, amount=amount)])
    assert (rules.CARD_TESTING_CARD in codes[1]) is fires


def test_the_decline_can_be_an_earlier_probe_not_this_one():
    _, codes = run([txn(0, amount=1.0, status="declined"), txn(60, amount=1.0), txn(120, amount=1.0)])
    assert codes[2] == [rules.CARD_TESTING_CARD]


@pytest.mark.parametrize("amount, fires", [(100.0, True), (99.99, False)])
def test_spike_floor_is_100_dollars_inclusive(amount, fires):
    norms = {"5815": 1.0}                                  # any amount is a huge ratio here
    _, codes = rules.score_customer(None, [t := txn(0, mcc="5815", amount=amount)], norms)
    assert (rules.AMOUNT_SPIKE in codes[t["txn_id"]]) is fires


def test_travel_needs_both_500_km_and_900_kmh():
    # ~430 km (NYC -> Washington) in 10 min: absurdly fast, but under 500 km
    _, codes = run([txn(0, where=NYC), txn(600, where=(38.90, -77.04))])
    assert codes[1] == []
    # 3,940 km in 4.5 h = ~875 km/h: far, but just under 900
    _, codes = run([txn(0, where=NYC), txn(int(4.5 * 3600), where=LA)])
    assert codes[1] == []


@pytest.mark.parametrize("gap, fires", [(540, True), (601, False)])
def test_merchant_window_is_10_min(gap, fires):
    state = None
    for i in range(4):
        state, _ = rules.score_merchant(state, [txn(i, card=f"c{i}", amount=1.0, status="declined")])
    last = txn(gap, card="c9", amount=1.0, status="declined")
    _, codes = rules.score_merchant(state, [last])
    assert (codes[last["txn_id"]] == [rules.CARD_TESTING_MERCHANT]) is fires


def test_merchant_state_drops_old_declines():
    state, _ = rules.score_merchant(None, [txn(0, amount=1.0, status="declined")])
    state, _ = rules.score_merchant(state, [txn(rules.KEEP_S + 10, amount=50.0)])
    assert state["declines"] == []


def test_a_repeated_txn_id_is_not_counted_again():
    t = txn(0)
    state, codes = run([t] * 5, one_by_one=False)
    assert codes == [[]] * 5
    assert len(state["cards"]["card_1"]["recent"]) == 1


def test_empty_input_keeps_state():
    state, _ = run([txn(0)])
    again, codes = rules.score_customer(copy.deepcopy(state), [], NORMS)
    assert codes == {} and again == state
