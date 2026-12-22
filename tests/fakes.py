"""Stand-ins for OpenAI and Snowflake, shared by the failure-policy and API tests. No network."""

from __future__ import annotations

from types import SimpleNamespace as NS

import httpx2
import openai

from explainer.queries import rule_definitions

ALERT_ID = "txn:0061a016-cba0-4515-938d-3ec7c9f8965d"
ALERT = {"alert_id": ALERT_ID, "action": "step_up", "reasons": ["AMOUNT_5X_NORM"], "amount": 981.5, "mcc": "5411",
         "amount_ratio": 7.74, "baseline_mean": 126.8, "baseline_source": "customer", "event_time": "2026-09-30 17:02:10"}
GOOD_ANSWER = "Step-up: $981.50 is 7.7 times the usual spend."

REQUEST = httpx2.Request("POST", "https://llm.test")


def timeout_error() -> openai.APITimeoutError:
    return openai.APITimeoutError(request=REQUEST)


def connection_error() -> openai.APIConnectionError:
    return openai.APIConnectionError(request=REQUEST)


def http_error(status: int) -> openai.APIStatusError:
    """The same class the SDK raises for this status."""
    cls = {400: openai.BadRequestError, 401: openai.AuthenticationError, 429: openai.RateLimitError}.get(
        status, openai.InternalServerError)
    return cls(f"HTTP {status}", response=httpx2.Response(status, request=REQUEST), body=None)


class FakeLLM:
    """Plays a script, one item per call: a string is an answer, an exception is raised. The last item repeats."""

    def __init__(self, *script):
        self.script, self.calls = list(script), []
        self.chat = NS(completions=NS(create=self.create))

    def create(self, **kwargs):
        self.calls.append(kwargs)
        item = self.script.pop(0) if len(self.script) > 1 else self.script[0]
        if isinstance(item, Exception):
            raise item
        return NS(choices=[NS(message=NS(content=item, tool_calls=None))])


def run_query(name: str, params: dict) -> list[dict]:
    """A Snowflake with one alert in it."""
    if name == "alert_detail":
        return [ALERT] if params["alert_id"] == ALERT_ID else []
    if name == "rule_definitions":
        return rule_definitions()
    if name == "rule_track_record":
        return [{"reason": params["reason"], "hits": 559, "fraud_hits": 109, "precision": 0.195}]
    return []
