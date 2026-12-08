"""streaming/features.py: trailing-only model features (#76). Pure Python."""

import json

import pytest

from streaming import features

T0 = 1_788_000_000.0
NYC, LA = (40.71, -74.01), (34.05, -118.24)
NORMS = {"5411": 60.0, "5815": 10.0}
_n = iter(range(10**9))


def txn(t, *, card="card_1", amount=20.0, mcc="5411", status="approved", where=None, merchant="m1"):
    lat, lon = where if where else (None, None)
    return {"txn_id": f"t{next(_n)}", "card_id": card, "customer_id": "c1", "merchant_id": merchant,
            "mcc": mcc, "amount": amount, "channel": "in_store" if where else "online",
            "lat": lat, "lon": lon, "status": status, "event_time": T0 + t}


def feats(txns, state=None):
    out = []
    for t in txns:
        state, f = features.customer_features(state, [t], NORMS)
        out.append(f[t["txn_id"]])
    return state, out


def test_every_allowlisted_feature_is_produced():
    _, f = feats([txn(0)])
    _, m = features.merchant_features(None, [txn(0)])
    produced = set(f[0]) | set(next(iter(m.values())))
    assert produced == set(features.FEATURES)


def test_first_txn_has_no_history():
    _, (f,) = feats([txn(0, where=NYC)])
    assert f["secs_since_last"] is None and f["card_n_24h"] == 0
    assert f["km_from_last_store"] is None and f["new_merchant"] == 1 and f["cold_start"] == 1


def test_windows_count_earlier_txns_only_never_this_one():
    _, f = feats([txn(0), txn(100), txn(200)])
    assert [x["card_n_5m"] for x in f] == [0, 1, 2]
    assert f[2]["secs_since_last"] == 100


def test_window_edges():
    _, f = feats([txn(0), txn(300), txn(301)])
    assert f[1]["card_n_5m"] == 1          # 300 s back is inside [ts - 300, ts)
    assert f[2]["card_n_5m"] == 1          # the one at 0 is now 301 s back


def test_a_later_txn_never_changes_an_earlier_txns_features():
    state, first = feats([txn(0), txn(60)])
    before = json.dumps(first)
    feats([txn(120), txn(180)], state)
    assert json.dumps(first) == before


def test_late_txn_sees_only_history_before_it_in_event_time():
    state, _ = feats([txn(0), txn(600)])
    _, (late,) = feats([txn(300)], state)          # arrives last, happened between them
    assert late["card_n_5m"] == 1 and late["secs_since_last"] == 300


def test_travel_speed_from_the_previous_store_txn():
    _, f = feats([txn(0, where=NYC), txn(3600, where=LA)])
    assert 3900 < f[1]["km_from_last_store"] < 4000
    assert 3900 < f[1]["kmh_from_last_store"] < 4000


def test_same_second_store_txns_are_not_infinite_speed():
    _, f = feats([txn(0, where=NYC), txn(0, where=LA)])
    assert f[1]["kmh_from_last_store"] == pytest.approx(f[1]["km_from_last_store"] * 60)


def test_declines_and_small_txns_are_counted_from_the_past():
    _, f = feats([txn(0, amount=1.0, status="declined"), txn(60, amount=2.0), txn(120, amount=50.0)])
    assert f[2]["card_small_10m"] == 2 and f[2]["card_declines_10m"] == 1
    assert f[0]["declined"] == 1 and f[0]["card_declines_10m"] == 0     # own status, not history


def test_amount_ratio_matches_the_rule_baseline():
    _, f = feats([txn(0, amount=300.0)])
    assert f[0]["amount_ratio"] == pytest.approx(5.0)                   # norm 60, cold start


def test_novelty_flags():
    _, f = feats([txn(0, merchant="a"), txn(60, merchant="a"), txn(120, merchant="b", mcc="5815")])
    assert [x["new_merchant"] for x in f] == [1, 0, 1]
    assert [x["new_mcc"] for x in f] == [1, 0, 1]


def test_merchant_features_count_distinct_declined_cards_before_this_txn():
    state = None
    for i, c in enumerate(["a", "a", "b"]):
        state, _ = features.merchant_features(state, [txn(i * 60, card=c, amount=1.0, status="declined")])
    t = txn(200, card="z", amount=1.0)
    _, m = features.merchant_features(state, [t])
    assert m[t["txn_id"]] == {"merch_declined_cards_10m": 2, "merch_n_1h": 3}


def test_state_is_json_and_bounded():
    state, _ = feats([txn(0), txn(features.CARD_KEEP_S + 10)])
    assert json.loads(json.dumps(state)) == state
    assert len(state["cards"]["card_1"]["history"]) == 1


# ---- pinned by the test review (each catches a one-line mutation that used to pass) ---------
def test_the_feature_list_is_exactly_the_20_agreed_in_76():
    assert features.FEATURES == (
        "secs_since_last", "card_n_5m", "card_n_1h", "card_n_24h", "card_merchants_1h",
        "card_small_10m", "card_declines_10m", "card_declines_24h",
        "km_from_last_store", "kmh_from_last_store",
        "amount_ratio", "cold_start", "new_merchant", "new_mcc",
        "merch_declined_cards_10m", "merch_n_1h", "amount", "online", "declined", "mcc")


def test_24h_window_edge():
    _, f = feats([txn(0), txn(86400), txn(86401)])
    assert f[1]["card_n_24h"] == 1          # exactly 24 h back: inside
    assert f[2]["card_n_24h"] == 1          # the one at 0 is now 24 h + 1 s back


def test_declines_24h_reach_past_the_hour():
    _, f = feats([txn(0, status="declined"), txn(7200)])
    assert f[1]["card_declines_24h"] == 1 and f[1]["card_declines_10m"] == 0


def test_merchants_1h_reach_past_10_minutes():
    _, f = feats([txn(0, merchant="a"), txn(1000, merchant="b"), txn(1800, merchant="c")])
    assert f[2]["card_merchants_1h"] == 2


def test_an_equal_timestamp_txn_is_not_history():
    _, f = feats([txn(0), txn(0)])
    assert f[1]["card_n_5m"] == 0 and f[1]["secs_since_last"] is None


def test_probe_amount_boundary_is_inclusive():
    _, f = feats([txn(0, amount=features.PROBE_MAX_AMOUNT), txn(60)])
    assert f[1]["card_small_10m"] == 1


def test_declined_txns_do_not_move_the_amount_baseline():
    _, f = feats([txn(0, amount=1000.0, status="declined"), txn(60, amount=60.0)])
    assert f[1]["amount_ratio"] == pytest.approx(1.0)                  # still the norm of 60


def test_late_store_txn_has_no_distance_and_never_replaces_the_newer_store():
    state, _ = feats([txn(0, where=NYC), txn(3600, where=LA)])
    state, (late,) = feats([txn(1800, where=NYC)], state)                # arrives last
    assert late["km_from_last_store"] is None and late["kmh_from_last_store"] is None
    _, (nxt,) = feats([txn(7200, where=LA)], state)
    assert nxt["km_from_last_store"] == pytest.approx(0.0, abs=0.01)    # measured from LA, not NYC


def test_online_flag():
    _, f = feats([txn(0), txn(60, where=NYC)])
    assert [x["online"] for x in f] == [1, 0]


def test_merchant_window_is_10_minutes():
    state = None
    for t, c in ((0, "a"), (700, "b")):
        state, _ = features.merchant_features(state, [txn(t, card=c, amount=1.0, status="declined")])
    t = txn(800, card="z")
    _, m = features.merchant_features(state, [t])
    assert m[t["txn_id"]]["merch_declined_cards_10m"] == 1              # "a" is 800 s back
