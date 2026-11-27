"""2.06: the scored/alerts contract checks (pure function, no Kafka)."""

from __future__ import annotations

from streaming.schemas import ALERT_FIELDS, RAW_FIELDS, SCORED_FIELDS
from tests.scored_check import checks


def scored(txn_id, card="c1", action="allow", reasons=()):
    v = {f: None for f in SCORED_FIELDS}
    v.update(txn_id=txn_id, card_id=card, action=action, reasons=list(reasons))
    return v


def alert(txn_id, card="c1", action="decline", reasons=("IMPOSSIBLE_TRAVEL",), kind="txn"):
    a = {f: None for f in ALERT_FIELDS}
    entity = card if kind == "txn" else "m1"
    a.update(alert_id=f"{kind}:{txn_id}", alert_type=kind, entity_id=entity, txn_id=txn_id, card_id=card,
             action=action, reasons=list(reasons))
    return a


def raw(txn_id):
    return (0, "c1", {f: txn_id if f == "txn_id" else None for f in RAW_FIELDS})


def result(raw_msgs, scored_msgs, alert_msgs):
    return {name: ok for name, ok, _ in checks(raw_msgs, scored_msgs, alert_msgs)}


GOOD_RAW = [raw("a"), raw("b"), (0, "x", None)]                           # incl. one malformed raw message
GOOD_SCORED = [(0, "c1", scored("a")), (0, "c1", scored("b", action="decline", reasons=["IMPOSSIBLE_TRAVEL"]))]
GOOD_ALERTS = [(0, "c1", alert("b"))]


def test_a_correct_run_passes_every_check():
    assert all(result(GOOD_RAW, GOOD_SCORED, GOOD_ALERTS).values())


def test_a_leaked_label_field_fails():
    bad = scored("a")
    bad["fraud_pattern"] = "velocity_burst"
    assert not result(GOOD_RAW, [(0, "c1", bad), GOOD_SCORED[1]], GOOD_ALERTS)["scored schema exact, no label fields"]


def test_a_card_on_two_partitions_fails():
    msgs = [(0, "c1", scored("a")), (1, "c1", GOOD_SCORED[1][2])]
    assert not result(GOOD_RAW, msgs, GOOD_ALERTS)["each card on one partition"]


def test_a_missing_alert_fails():
    assert not result(GOOD_RAW, GOOD_SCORED, [])["txn alerts = non-allow scored txns"]


def test_an_alert_that_disagrees_with_its_txn_fails():
    wrong = [(0, "c1", alert("b", action="review"))]
    assert not result(GOOD_RAW, GOOD_SCORED, wrong)["txn alerts match their scored txn (card, action, reasons)"]


def test_allow_with_reasons_fails():
    msgs = [(0, "c1", scored("a", reasons=["VEL_5_IN_10M"])), GOOD_SCORED[1]]
    assert not result(GOOD_RAW, msgs, GOOD_ALERTS)["actions valid, allow <=> no reasons"]


def test_a_scored_txn_not_in_raw_fails():
    msgs = GOOD_SCORED + [(0, "c1", scored("ghost"))]
    assert not result(GOOD_RAW, msgs, GOOD_ALERTS)["every scored txn is a raw txn"]


def test_duplicates_are_tolerated():
    assert all(result(GOOD_RAW, GOOD_SCORED * 2, GOOD_ALERTS * 2).values())
