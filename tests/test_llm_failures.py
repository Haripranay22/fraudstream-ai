"""The LLM failure policy (#124): what is retried, when we give up, and what the analyst still gets."""

from __future__ import annotations

import json
import logging

import pytest

from explainer import llm
from explainer.explain import AlertNotFound, explain
from explainer.llm import RetryPolicy, make_client
from tests.fakes import ALERT_ID, GOOD_ANSWER, FakeLLM, connection_error, http_error, run_query, timeout_error


class Clock:
    """Fake time: sleeping moves it forward instead of waiting."""

    def __init__(self):
        self.now, self.sleeps = 0.0, []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(llm, "time", c)
    monkeypatch.setattr(llm.random, "uniform", lambda low, high: 1.0)      # no jitter: exact waits
    return c


@pytest.mark.parametrize("error", [timeout_error(), connection_error(), http_error(429), http_error(500), http_error(503)],
                         ids=lambda e: f"{type(e).__name__}-{getattr(e, 'status_code', '')}")
def test_a_passing_failure_is_retried_with_backoff(clock, error):
    client = FakeLLM(error, error, GOOD_ANSWER)
    out = explain(ALERT_ID, run_query, client)
    assert out.status == "ok" and out.explanation == GOOD_ANSWER
    assert out.attempts == 3 and clock.sleeps == [1, 2]                    # doubles each time


@pytest.mark.parametrize("status", [400, 401])
def test_a_permanent_failure_is_not_retried(clock, status):
    client = FakeLLM(http_error(status), GOOD_ANSWER)
    out = explain(ALERT_ID, run_query, client)
    assert out.status == "llm_unavailable" and len(client.calls) == 1 and clock.sleeps == []


def test_when_the_model_stays_down_the_analyst_still_gets_the_rule_evidence(clock):
    out = explain(ALERT_ID, run_query, FakeLLM(timeout_error()))
    assert out.status == "llm_unavailable" and out.explanation is None and out.attempts == 3
    assert out.action == "step_up" and out.reasons == ["AMOUNT_5X_NORM"]
    assert "7.7×" in out.evidence[0].detail and "19.5%" in out.track_record


def test_no_key_means_no_call_but_still_a_result():
    out = explain(ALERT_ID, run_query, client=None)
    assert out.status == "llm_unavailable" and out.attempts == 0 and out.evidence


def test_the_total_time_is_capped(clock):
    """Every call hangs until its timeout: 20 s + 1 s wait + 20 s + 2 s wait leaves 2 s, not another 20."""
    class Hanging(FakeLLM):
        def create(self, **kwargs):
            clock.now += kwargs["timeout"]
            return super().create(**kwargs)

    client = Hanging(timeout_error())
    explain(ALERT_ID, run_query, client, policy=RetryPolicy(timeout_s=20, max_attempts=3, total_s=45))
    assert [c["timeout"] for c in client.calls] == [20, 20, 2] and clock.now == 45


def test_no_wait_that_would_outlast_the_time_left(clock):
    client = FakeLLM(http_error(429))
    explain(ALERT_ID, run_query, client, policy=RetryPolicy(total_s=0.5))
    assert len(client.calls) == 1 and clock.sleeps == []


def test_a_draft_whose_correction_fails_is_not_shown(clock):
    out = explain(ALERT_ID, run_query, FakeLLM("The card had 12 frauds.", timeout_error()))
    assert out.status == "llm_unavailable" and out.explanation is None


def test_an_unbacked_number_gets_one_correction_then_is_flagged(clock):
    client = FakeLLM("The card had 12 frauds.")
    out = explain(ALERT_ID, run_query, client)
    assert out.status == "ungrounded" and out.unbacked_numbers == ["12"] and len(client.calls) == 2


def test_unknown_alert_never_reaches_the_model():
    client = FakeLLM(GOOD_ANSWER)
    for alert_id in ("txn:does-not-exist", "not an alert id"):
        with pytest.raises(AlertNotFound):
            explain(alert_id, run_query, client)
    assert client.calls == []


def test_the_sdks_own_retries_are_off(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    assert make_client().max_retries == 0
    monkeypatch.delenv("OPENAI_API_KEY")
    assert make_client() is None


def test_every_attempt_is_logged_without_the_error_text(clock, caplog):
    caplog.set_level(logging.INFO, logger="explainer")
    explain(ALERT_ID, run_query, FakeLLM(http_error(429), GOOD_ANSWER))
    calls = [e for e in map(json.loads, caplog.messages) if e["event"] == "llm_call"]
    assert [(e["attempt"], e["outcome"], e["error"], e["http_status"]) for e in calls] == [
        (1, "retrying", "RateLimitError", 429), (2, "ok", None, None)]
    assert all(e["alert_id"] == ALERT_ID for e in calls) and "HTTP 429" not in caplog.text
