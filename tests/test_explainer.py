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
    assert {t["function"]["name"] for t in tool_schemas()} == set(QUERIES) - {"rule_track_record"}   # code-only (#123)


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
    assert out.status == "ok"
    assert [q.model_dump() for q in out.queries] == [{"query": "alert_detail", "params": {"alert_id": "txn:t1"}, "rows": 1}]
    assert len(client.calls) == 2 and client.calls[0]["temperature"] == 0


def test_ungrounded_answer_gets_one_retry_then_is_flagged():
    client = FakeOpenAI(["Declined: 1,507 km at 1,943 km/h, 12 prior frauds.", "Declined: 1,507 km apart."])
    out = explain("txn:t1", runner, client)
    assert out.status == "ok" and out.explanation == "Declined: 1,507 km apart."
    still_bad = explain("txn:t1", runner, FakeOpenAI(["12 frauds.", "Still 12 frauds."]))
    assert still_bad.status == "ungrounded" and still_bad.unbacked_numbers == ["12"]


def test_any_reliability_claim_by_the_model_is_caught():
    from explainer.grounding import reliability_claims
    assert reliability_claims("This rule is reliable. It fired on 6 txns.") == ["This rule is reliable."]
    assert reliability_claims("The rule is right about 19.5% of the time.") == ["The rule is right about 19.5% of the time."]
    assert reliability_claims("Its precision is not available.")
    assert reliability_claims("The shadow model scored it 97%. The travel speed was 1,943.3 km/h.") == []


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
    assert calls == ["alert_detail"] and len(out.queries) == 1


def test_merchant_alert_detail_ignores_the_trigger_txns_card_features():
    assert "AND a.alert_type = 'txn'" in QUERIES["alert_detail"].sql


def test_rule_track_record_only_accepts_real_reason_codes():
    from explainer.queries import REASON_CODES
    assert validate("rule_track_record", {"reason": "CARD_TEST_FOLLOWUP"})
    with pytest.raises(ValueError):
        validate("rule_track_record", {"reason": "Card recently tested"})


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
    assert out.explanation.startswith("Declined") and out.status == "ok"
    assert "tools" not in client.calls[-1]            # the last call had no tools: it had to answer


def test_empty_answer_twice_counts_as_no_answer():
    out = explain("txn:t1", runner, FakeOpenAI(["", ""]))
    assert out.status == "llm_unavailable" and out.explanation is None


@pytest.mark.parametrize("text", [
    "The card lost $1,234 today.",                 # thousands separator
    "Fraud rate on this rule is 37%.",             # a percentage no result contains
    "Travel speed was 1943.9 km/h.",               # close to a real value, but not it
])
def test_sneaky_invented_numbers_are_caught(text):
    assert ungrounded(text, RESULTS)


# ---- #123: the AI once said "right about 65% of the time" (real figure: 19.5%) and the check passed it -----------

ALERT = "txn:0061a016-cba0-4515-938d-3ec7c9f8965d"      # "65" is inside this id
DETAIL = {"alert_id": ALERT, "action": "step_up", "reasons": ["AMOUNT_5X_NORM"], "amount": 981.5, "amount_ratio": 7.74,
          "event_time": "2026-09-30 17:02:10", "merchant_id": "merch_00158"}
TRACK = {"AMOUNT_5X_NORM": (531, 104, 0.1959), "VEL_5_IN_10M": (892, 404, 0.4529)}


def record_runner(name, params):
    if name == "alert_detail":
        return [DETAIL]
    if name == "rule_definitions":
        return rule_definitions()
    assert name == "rule_track_record"
    if params["reason"] not in TRACK:
        return [{"reason": params["reason"], "note": "no evaluated hits for this rule yet: precision not available"}]
    hits, fraud, precision = TRACK[params["reason"]]
    return [{"reason": params["reason"], "hits": hits, "fraud_hits": fraud, "precision": precision}]


def test_digits_inside_an_id_do_not_back_a_number():
    assert ungrounded("The rule is right 65% of the time.", [[DETAIL]], f"Explain alert {ALERT}.") == ["65%"]
    assert ungrounded("The card made 158 purchases.", [[DETAIL]]) == ["158"]


def test_ids_and_codes_can_be_quoted_whole():
    text = f"Alert {ALERT} ({ALERT.split(':')[1]}) at merch_00158 fired AMOUNT_5X_NORM."
    assert ungrounded(text, [[DETAIL]]) == []


def test_a_date_or_count_does_not_back_a_percentage():
    assert ungrounded("It happened on 2026-09-30 at 17:02.", [[DETAIL]]) == []
    assert ungrounded("The rule is right 30% of the time.", [[DETAIL]]) == ["30%"]
    assert ungrounded("17% were declined.", [[{"card_txns_10m": 17}]]) == ["17%"]
    assert ungrounded("At least 50% were declined.", [rule_definitions()]) == []


def test_track_record_is_the_fired_rules_and_written_by_code():
    out = explain(ALERT, record_runner, FakeOpenAI(["Step-up: $981.50 is 7.7 times the usual spend."]))
    assert out.status == "ok"
    assert out.track_record == ("Rule track record: AMOUNT_5X_NORM hits were fraud 19.6% of the time (104 of 531) "
                                "on this synthetic data.")
    assert [q.params for q in out.queries if q.query == "rule_track_record"] == [{"reason": "AMOUNT_5X_NORM"}]


def test_track_record_covers_every_fired_rule_and_says_when_there_is_none():
    from explainer.explain import track_record
    line = track_record(["VEL_5_IN_10M", "CARD_TEST_MERCHANT"], record_runner)
    assert "VEL_5_IN_10M hits were fraud 45.3% of the time (404 of 892)" in line
    assert "CARD_TEST_MERCHANT has no measured precision yet." in line
    assert track_record([], record_runner) == ""


def test_the_models_own_reliability_claim_is_retried_then_flagged():
    claim = "Step-up on amount. The rule is right about 65% of the time."
    fixed = explain(ALERT, record_runner, FakeOpenAI([claim, "Step-up on amount."]))
    assert fixed.status == "ok" and "65%" not in fixed.explanation
    still_bad = explain(ALERT, record_runner, FakeOpenAI([claim, claim]))
    assert still_bad.status == "ungrounded" and still_bad.unbacked_numbers == ["65%"] and still_bad.reliability_claims


def test_the_model_cannot_call_the_track_record_itself():
    class Guesser(FakeOpenAI):
        def create(self, **kw):
            self.calls.append(kw)
            if len(self.calls) == 1:
                tc = NS(id="c1", function=NS(name="rule_track_record", arguments=json.dumps({"reason": "VEL_5_IN_10M"})))
                return NS(choices=[NS(message=NS(content=None, tool_calls=[tc]))])
            return NS(choices=[NS(message=NS(content="Step-up on amount.", tool_calls=None))])

    client = Guesser([])
    out = explain(ALERT, record_runner, client)
    assert "not available" in client.calls[1]["messages"][3]["content"]
    assert "VEL_5_IN_10M" not in out.track_record


def test_the_model_always_gets_the_fired_rules_threshold():
    """Left to look it up, it once wrote "1700.66 km/h exceeds the threshold of 1700.66 km/h"."""
    client = FakeOpenAI(["Step-up on amount."])
    explain(ALERT, record_runner, client)
    facts = client.calls[0]["messages"][1]["content"]
    assert "at least 5 times" in facts and "900 km/h" not in facts      # the fired rule only


def test_card_testing_and_velocity_alerts_always_get_the_card_history():
    asked = []

    def run(name, params):
        asked.append((name, params))
        if name == "alert_detail":
            return [{**DETAIL, "reasons": ["CARD_TEST_FOLLOWUP"], "card_id": "card_0000760"}]
        return rule_definitions() if name == "rule_definitions" else []

    explain(ALERT, run, FakeOpenAI(["Step-up."]))
    assert ("card_recent_txns", {"card_id": "card_0000760", "until": "2026-09-30 17:02:10"}) in asked


def test_the_retry_can_still_use_tools():
    client = FakeOpenAI(["12 frauds.", "Declined."])
    explain("txn:t1", runner, client)
    assert "tools" in client.calls[-1]
