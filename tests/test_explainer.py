"""Stage 5: whitelist, number check, and the tool-calling loop (fake OpenAI client, fake Snowflake)."""

from __future__ import annotations

import json
from types import SimpleNamespace as NS

import pytest

from explainer.explain import explain
from explainer.grounding import ungrounded
from explainer.queries import QUERIES, rule_definitions, tool_schemas, validate


# ---- whitelist ----------------------------------------------------------------

def test_only_known_queries_with_exact_params():
    assert validate("merchant_profile", {"merchant_id": "merch_00163"})
    with pytest.raises(ValueError):
        validate("drop_table", {})
    with pytest.raises(ValueError):
        validate("merchant_profile", {"merchant_id": "merch_1", "extra": "x"})
    with pytest.raises(ValueError):
        validate("merchant_profile", {"merchant_id": "merch_1'; DROP TABLE x; --"})


def test_queries_are_read_only_and_never_read_labels():
    for q in QUERIES.values():
        sql = q.sql.upper()
        assert not any(w in sql for w in ("INSERT", "UPDATE", "DELETE", "MERGE", "DROP", "CREATE"))
        assert "FRAUD_PATTERN" not in sql and "EVAL_TRANSACTIONS" not in sql and "STG_LABELS" not in sql


def test_tool_schemas_cover_the_whitelist():
    assert {t["function"]["name"] for t in tool_schemas()} == set(QUERIES)


def test_rule_definitions_quote_the_live_thresholds():
    text = json.dumps(rule_definitions())
    assert "900 km/h" in text and "5 or more txns" in text


# ---- number check ---------------------------------------------------------------

RESULTS = [[{"amount": 3.22, "travel_km": 1506.6255, "travel_kmh": 1943.273, "travel_gap_s": 2791.09,
             "event_time": "2026-09-05 01:09:45", "merchant_id": "merch_00163"}],
           [{"reason": "IMPOSSIBLE_TRAVEL", "precision": 0.8922, "hits": 102}]]


def test_numbers_from_results_pass_with_rounding_and_percent():
    answer = ("Declined: $3.22 at merch_00163 on 2026-09-05 at 01:09, 1,507 km from the last in-store txn at "
              "1,943 km/h. This rule is right 89% of the time (102 hits).")
    assert ungrounded(answer, RESULTS) == []


def test_invented_numbers_are_caught():
    assert ungrounded("The card was used 7 times and lost $2,500.", RESULTS) == ["7", "$2,500".lstrip("$")]


# ---- the loop -------------------------------------------------------------------

class FakeOpenAI:
    """Round 1: ask for alert_detail. Round 2: answer. Retry round: corrected answer."""

    def __init__(self, answers):
        self.answers, self.calls = list(answers), []
        self.chat = NS(completions=NS(create=self.create))

    def create(self, **kw):
        self.calls.append(kw)
        if len(self.calls) == 1:
            tc = NS(id="c1", function=NS(name="alert_detail", arguments=json.dumps({"alert_id": "txn:t1"})))
            return NS(choices=[NS(message=NS(content=None, tool_calls=[tc]))])
        return NS(choices=[NS(message=NS(content=self.answers.pop(0), tool_calls=None))])


def runner(name, params):
    assert name == "alert_detail"
    return [{"action": "decline", "travel_km": 1506.6, "travel_kmh": 1943.3}]


def test_grounded_answer_passes_first_time():
    client = FakeOpenAI(["Declined: 1,507 km apart at 1,943 km/h."])
    out = explain("txn:t1", runner, client)
    assert out["ungrounded"] == [] and out["queries"] == [{"query": "alert_detail", "params": {"alert_id": "txn:t1"},
                                                           "rows": 1}]
    assert len(client.calls) == 2 and client.calls[0]["temperature"] == 0


def test_ungrounded_answer_gets_one_retry_then_is_flagged():
    client = FakeOpenAI(["Declined: 1,507 km at 1,943 km/h, 12 prior frauds.", "Declined: 1,507 km apart."])
    out = explain("txn:t1", runner, client)
    assert out["ungrounded"] == [] and out["answer"] == "Declined: 1,507 km apart."
    still_bad = explain("txn:t1", runner, FakeOpenAI(["12 frauds.", "Still 12 frauds."]))
    assert still_bad["ungrounded"] == ["12"]


def test_reliability_claims_need_a_number():
    from explainer.grounding import unbacked_claims
    assert unbacked_claims("This rule is reliable. It fired on 6 txns.") == ["This rule is reliable."]
    assert unbacked_claims("The rule is right 65% of the time, so it is fairly reliable.") == []
    assert unbacked_claims("Its precision is not available.") == []


def test_same_query_twice_runs_once():
    calls = []

    def counting_runner(name, params):
        calls.append(name)
        return [{"x": 1}]

    class Twice(FakeOpenAI):
        def create(self, **kw):
            self.calls.append(kw)
            if len(self.calls) == 1:
                tc = [NS(id=f"c{i}", function=NS(name="alert_detail", arguments=json.dumps({"alert_id": "txn:t1"})))
                      for i in range(2)]
                return NS(choices=[NS(message=NS(content=None, tool_calls=tc))])
            return NS(choices=[NS(message=NS(content="ok", tool_calls=None))])

    out = explain("txn:t1", counting_runner, Twice([]))
    assert calls == ["alert_detail"] and len(out["queries"]) == 1


def test_merchant_alert_detail_ignores_the_trigger_txns_card_features():
    assert "AND a.alert_type = 'txn'" in QUERIES["alert_detail"].sql


def test_rule_track_record_only_accepts_real_reason_codes():
    from explainer.queries import REASON_CODES
    assert validate("rule_track_record", {"reason": "CARD_TEST_FOLLOWUP"})
    with pytest.raises(ValueError):
        validate("rule_track_record", {"reason": "Card recently tested"})
    schema = next(t for t in tool_schemas() if t["function"]["name"] == "rule_track_record")
    assert schema["function"]["parameters"]["properties"]["reason"]["enum"] == list(REASON_CODES)


def test_alert_detail_is_trimmed_to_the_fired_rules():
    from explainer.queries import relevant
    row = {"alert_id": "txn:a", "reasons": ["CARD_TEST_FOLLOWUP"], "amount": 425.03, "travel_kmh": 0.22,
           "card_probes_10m": 3, "amount_ratio": 1.37, "model_score": 0.0, "lat": None}
    out = relevant(row)
    assert "travel_kmh" not in out and "amount_ratio" not in out and out["card_probes_10m"] == 3
    assert "model_score_note" in out


class EndlessTools:
    """Keeps asking for the same tool forever; answers only when called without tools."""

    def __init__(self):
        self.calls = []
        self.chat = NS(completions=NS(create=self.create))

    def create(self, **kw):
        self.calls.append(kw)
        if "tools" in kw:
            tc = NS(id=f"c{len(self.calls)}", function=NS(name="alert_detail", arguments=json.dumps({"alert_id": "txn:t1"})))
            return NS(choices=[NS(message=NS(content=None, tool_calls=[tc]))])
        return NS(choices=[NS(message=NS(content="Declined: IMPOSSIBLE_TRAVEL at 1943.3 km/h.", tool_calls=None))])


def test_model_that_never_stops_calling_tools_is_forced_to_answer():
    client = EndlessTools()
    out = explain("txn:t1", runner, client)
    assert out["answer"].startswith("Declined") and not out["ungrounded"]
    assert "tools" not in client.calls[-1]            # the last call had no tools: it had to answer


def test_empty_answer_is_flagged_not_returned_as_fine():
    out = explain("txn:t1", runner, FakeOpenAI(["", ""]))
    assert out["ungrounded"] == ["empty answer"]


@pytest.mark.parametrize("text", [
    "The card lost $1,234 today.",                 # thousands separator
    "Fraud rate on this rule is 37%.",             # a percentage no result contains
    "Travel speed was 1943.9 km/h.",               # close to a real value, but not it
])
def test_sneaky_invented_numbers_are_caught(text):
    assert ungrounded(text, RESULTS)

