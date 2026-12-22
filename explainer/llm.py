"""LLM failure policy (#124): one place decides how long we wait for the model, what we retry, and when we give up.

Giving up raises LLMUnavailable; explain() turns that into a normal result without an AI explanation.
"""

from __future__ import annotations

import json
import logging
import os
import random
import time
from dataclasses import dataclass

import openai

DEFAULT_MODEL = "gpt-4.1-mini"     # override with OPENAI_MODEL in .env
log = logging.getLogger("explainer.llm")


class LLMUnavailable(Exception):
    """The model gave no usable answer within the policy."""


@dataclass(frozen=True)
class RetryPolicy:
    timeout_s: float = 20      # one call: normal answers take 1-5 s, so 20 s means something is wrong
    max_attempts: int = 3      # tries per call, the first one included
    total_s: float = 45        # one whole explanation: it can need several calls (tool rounds, the correction)
    backoff_s: float = 1       # wait about 1 s, then about 2 s


def policy_from_env() -> RetryPolicy:
    d = RetryPolicy()
    return RetryPolicy(timeout_s=float(os.environ.get("OPENAI_TIMEOUT_S") or d.timeout_s),
                       max_attempts=int(os.environ.get("OPENAI_MAX_ATTEMPTS") or d.max_attempts),
                       total_s=float(os.environ.get("OPENAI_TOTAL_S") or d.total_s))


def model_from_env() -> str:
    return os.environ.get("OPENAI_MODEL") or DEFAULT_MODEL


def make_client() -> openai.OpenAI | None:
    """None without a key: explain() then answers with the rule evidence only."""
    if not os.environ.get("OPENAI_API_KEY"):
        return None
    # The SDK retries twice on its own. Off: otherwise 3 of our attempts would really be 9, and none of them logged.
    return openai.OpenAI(max_retries=0)


def is_retryable(error: openai.OpenAIError) -> bool:
    """Only failures that can pass by themselves. A bad key or a bad request fails the same way every time."""
    if isinstance(error, openai.APIStatusError):
        return error.status_code == 429 or error.status_code >= 500
    return isinstance(error, openai.APIConnectionError)      # includes APITimeoutError


class LLM:
    """The model for ONE explanation: applies the policy to every call, and counts and logs the attempts."""

    def __init__(self, client, model: str, alert_id: str, policy: RetryPolicy):
        self.client, self.model, self.alert_id, self.policy = client, model, alert_id, policy
        self.attempts = 0
        self.deadline = time.monotonic() + policy.total_s

    def time_left(self) -> float:
        return self.deadline - time.monotonic()

    def call(self, messages: list[dict], **options):
        """-> the model's message. Raises LLMUnavailable once the policy is used up."""
        if self.client is None:
            raise LLMUnavailable("no LLM configured")
        for attempt in range(1, self.policy.max_attempts + 1):
            if self.time_left() <= 0:
                raise LLMUnavailable("total time used up")
            self.attempts += 1
            started = time.monotonic()
            try:
                response = self.client.chat.completions.create(
                    model=self.model, messages=messages, temperature=0,
                    timeout=min(self.policy.timeout_s, self.time_left()), **options)
            except openai.OpenAIError as error:
                wait_s = self._wait_before_next(attempt, error)
                self._log(attempt, started, "gave_up" if wait_s is None else "retrying", error)
                if wait_s is None:
                    raise LLMUnavailable(type(error).__name__) from error
                time.sleep(wait_s)
                continue
            self._log(attempt, started, "ok")
            if not response.choices:
                raise LLMUnavailable("response without choices")
            return response.choices[0].message
        raise LLMUnavailable("no attempts allowed")      # only if max_attempts < 1

    def _wait_before_next(self, attempt: int, error: openai.OpenAIError) -> float | None:
        """Seconds to wait before the next try, or None to stop."""
        if attempt >= self.policy.max_attempts or not is_retryable(error):
            return None
        # Jitter: callers that failed together must not all come back at the same moment
        wait_s = self.policy.backoff_s * 2 ** (attempt - 1) * random.uniform(0.5, 1.5)
        return wait_s if wait_s < self.time_left() else None

    def _log(self, attempt: int, started: float, outcome: str, error: Exception | None = None) -> None:
        # The error's class and status only: its message can repeat the prompt, which holds customer data
        entry = {"event": "llm_call", "alert_id": self.alert_id, "attempt": attempt, "outcome": outcome,
                 "latency_ms": round((time.monotonic() - started) * 1000),
                 "error": type(error).__name__ if error else None, "http_status": getattr(error, "status_code", None)}
        log.log(logging.WARNING if error else logging.INFO, json.dumps(entry))
