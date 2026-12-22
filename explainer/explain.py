"""5.03 explain an alert (#110): OpenAI tool calling over the whitelisted queries, then the number check.
The model explains the evidence; the rule's track record is looked up and written by code (#123).
If the model fails, the result still carries the rule evidence (#124, policy in explainer/llm.py).

Run: python -m explainer.explain txn:<txn_id>        (or: make explain ALERT=txn:<txn_id>)
Needs SNOWFLAKE_* in .env, and OPENAI_API_KEY (+ optional OPENAI_MODEL) for the AI part.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from typing import Literal

from pydantic import BaseModel

from explainer.evidence import evidence, reasons_of
from explainer.grounding import reliability_claims, ungrounded
from explainer.llm import DEFAULT_MODEL, LLM, LLMUnavailable, RetryPolicy, make_client, model_from_env, policy_from_env
from explainer.queries import QUERIES, REASON_CODES, tool_schemas, validate

MAX_TOOL_ROUNDS = 6
CARD_HISTORY_RULES = {"VEL_5_IN_10M", "CARD_TEST_PROBE", "CARD_TEST_FOLLOWUP"}   # explained by the card's recent txns
log = logging.getLogger("explainer.explain")

SYSTEM = """You explain card-fraud alerts to a bank analyst, in plain English, 4-8 short sentences.
Rules (strict):
- Use ONLY numbers that appear in tool results. Never estimate, compute new numbers, or invent any. If you need a
  number you don't have, call a tool; if no tool has it, say it's not available.
- Start with the decision and its reason code(s). For EACH reason, quote the actual value from alert_detail that
  triggered it next to the rule's threshold (e.g. card_txns_10m vs "5 or more", travel_kmh vs 900 km/h,
  amount_ratio vs 5x). For velocity or card testing, also use card_recent_txns.
- For CARD_TEST_FOLLOWUP, use card_recent_txns to say when and where the earlier small probe charges happened.
- Do NOT say how reliable, accurate or precise a rule is, and don't say that figure is missing: the measured track
  record is added below your text automatically.
- For merchant alerts, talk about the merchant (distinct cards, decline share); there is no single card.
- If model_score is present, mention it once as context (the shadow model's score, as a %); it does not decide.
- Only discuss facts related to the reasons that fired.
- You do NOT know whether the alert is really fraud. Never claim it is or isn't; say what the evidence shows.
- The facts every explanation needs (alert_detail, rule_definitions, ...) come with the question. Take each threshold from
  rule_definitions. Call a tool only if you need more, e.g. the customer's usual spend or the merchant's profile."""


class AlertNotFound(Exception):
    pass


class RuleEvidence(BaseModel):
    rule: str
    detail: str


class QueryRun(BaseModel):
    query: str
    params: dict[str, str]
    rows: int


class ExplainResult(BaseModel):
    """Written by code, always there: action, reasons, evidence, track_record. Written by the AI: explanation."""
    alert_id: str
    status: Literal["ok", "ungrounded", "llm_unavailable"]
    action: str | None
    reasons: list[str]
    evidence: list[RuleEvidence]
    track_record: str
    explanation: str | None              # None when llm_unavailable; unverified when ungrounded
    unbacked_numbers: list[str] = []     # numbers no query result supports
    reliability_claims: list[str] = []   # sentences where the AI judged a rule, which it may not do (#123)
    attempts: int                        # every call made to the model: tool rounds and retries included
    latency_ms: int
    model: str
    queries: list[QueryRun]


class Lookups:
    """Runs whitelisted queries for one explanation and remembers the results: the only facts the answer may use."""

    def __init__(self, run_query):
        self.run_query = run_query
        self.runs: list[QueryRun] = []
        self.results: dict[tuple, list[dict]] = {}

    def fetch(self, name: str, params: dict) -> list[dict]:
        params = validate(name, params)
        key = (name, json.dumps(params, sort_keys=True))
        if key not in self.results:              # same query twice in one explanation: run it once
            self.results[key] = self.run_query(name, params)
            self.runs.append(QueryRun(query=name, params=params, rows=len(self.results[key])))
        return self.results[key]

    def fetch_for_model(self, name: str, arguments: str) -> str:
        """A tool call by the model. A call the whitelist rejects goes back as an error it can correct."""
        try:
            if name in QUERIES and not QUERIES[name].model_tool:
                raise ValueError(f"{name} is not available to you")
            params = json.loads(arguments or "{}")
            if not isinstance(params, dict):
                raise ValueError("arguments must be a JSON object")
        except ValueError as e:                  # includes JSONDecodeError
            return json.dumps({"error": str(e)})
        try:
            validate(name, params)
        except ValueError as e:
            return json.dumps({"error": str(e)})
        return json.dumps(self.fetch(name, params), default=str)


def find_alert(alert_id: str, lookups: Lookups) -> dict:
    try:
        rows = lookups.fetch("alert_detail", {"alert_id": alert_id})
    except ValueError:                           # not even shaped like an alert id
        rows = []
    if not rows:
        raise AlertNotFound(alert_id)
    return rows[0]


def required_facts(alert: dict, reasons: list[str], lookups: Lookups) -> dict:
    """What every explanation needs. Left to the model, it sometimes skipped a lookup and guessed (#123)."""
    facts = {"alert_detail": [alert]}
    if reasons:
        facts["rule_definitions"] = [d for d in lookups.fetch("rule_definitions", {}) if d["reason"] in reasons]
    if CARD_HISTORY_RULES & set(reasons) and alert.get("card_id"):
        facts["card_recent_txns"] = lookups.fetch("card_recent_txns", {"card_id": alert["card_id"],
                                                                       "until": str(alert["event_time"])})
    return facts


def track_record(reasons: list[str], fetch) -> str:
    """One sentence per fired rule on how often its hits were fraud. Written by code, so the rule and figure can't be wrong."""
    lines = []
    for reason in dict.fromkeys(r for r in reasons if r in REASON_CODES):
        rows = fetch("rule_track_record", {"reason": reason})
        if rows and rows[0].get("precision") is not None:
            r = rows[0]
            lines.append(f"{reason} hits were fraud {r['precision']:.1%} of the time "
                         f"({int(r['fraud_hits']):,} of {int(r['hits']):,}) on this synthetic data.")
        else:
            lines.append(f"{reason} has no measured precision yet.")
    return "Rule track record: " + " ".join(lines) if lines else ""


def ask(llm: LLM, messages: list[dict], lookups: Lookups) -> str:
    """Let the model call tools until it answers."""
    for _ in range(MAX_TOOL_ROUNDS):
        msg = llm.call(messages, tools=tool_schemas())
        if not msg.tool_calls:
            return (msg.content or "").strip()
        messages.append({"role": "assistant", "content": msg.content or "",
                         "tool_calls": [{"id": t.id, "type": "function",
                                         "function": {"name": t.function.name, "arguments": t.function.arguments}}
                                        for t in msg.tool_calls]})
        for t in msg.tool_calls:
            messages.append({"role": "tool", "tool_call_id": t.id,
                             "content": lookups.fetch_for_model(t.function.name, t.function.arguments)})
    # still asking for tools after MAX_TOOL_ROUNDS: make it answer with what it has, no more tools
    messages.append({"role": "user", "content": "Stop calling tools. Answer now using only the results above."})
    return (llm.call(messages).content or "").strip()


def write_explanation(llm: LLM, question: str, facts: dict, lookups: Lookups) -> tuple[str, list[str], list[str]]:
    """-> (text, unbacked numbers, reliability claims). One correction round if the first draft fails the check."""
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": f"{question}\n\nQuery results:\n{json.dumps(facts, default=str)}"}]

    def check(text: str) -> tuple[list[str], list[str]]:
        return ungrounded(text, list(lookups.results.values()), question), reliability_claims(text)

    text = ask(llm, messages, lookups)
    numbers, claims = check(text)
    if numbers or claims or not text:
        problems = [f"number not in any tool result: {n}" for n in numbers]
        problems += [f'reliability claim: "{c}"' for c in claims]
        messages += [{"role": "assistant", "content": text},
                     {"role": "user", "content": "Fix these and rewrite the whole explanation: "
                                                 + ("; ".join(problems) or "empty answer")
                                                 + ". Use only numbers from tool results, and remove any sentence on how "
                                                   "reliable a rule is."}]
        text = ask(llm, messages, lookups)
        numbers, claims = check(text)
    if not text:
        raise LLMUnavailable("empty answer twice")
    return text, numbers, claims


def explain(alert_id: str, run_query, client, model: str = DEFAULT_MODEL,
            policy: RetryPolicy = RetryPolicy()) -> ExplainResult:
    """Explain one alert. `run_query(name, params)` runs a whitelisted query; `client` is an OpenAI client, or None.
    Raises AlertNotFound. A slow or failing model never raises: status says what happened."""
    started = time.monotonic()
    lookups = Lookups(run_query)
    alert = find_alert(alert_id, lookups)
    reasons = reasons_of(alert.get("reasons"))
    facts = required_facts(alert, reasons, lookups)
    llm = LLM(client, model, alert_id, policy)       # its time budget starts here, after our own queries

    text, numbers, claims, failure = None, [], [], None
    try:
        text, numbers, claims = write_explanation(llm, f"Explain alert {alert_id}.", facts, lookups)
        status = "ungrounded" if numbers or claims else "ok"
    except LLMUnavailable as e:
        status, failure = "llm_unavailable", str(e)

    result = ExplainResult(
        alert_id=alert_id, status=status, action=alert.get("action"), reasons=reasons,
        evidence=[RuleEvidence(rule=rule, detail=detail) for rule, detail in evidence(alert)],
        # Looked up after the number check, so its figures can't back a number the model made up
        track_record=track_record(reasons, lookups.fetch),
        explanation=text, unbacked_numbers=numbers, reliability_claims=claims,
        attempts=llm.attempts, latency_ms=round((time.monotonic() - started) * 1000), model=model, queries=lookups.runs)
    log.info(json.dumps({"event": "explain", "alert_id": alert_id, "status": status, "failure": failure,
                         "attempts": result.attempts, "latency_ms": result.latency_ms, "model": model}))
    return result


def as_text(result: ExplainResult) -> str:
    """The result for a terminal: the AI's text, or the rule evidence when there is none."""
    body = result.explanation or "\n".join(f"{e.rule}: {e.detail}" for e in result.evidence)
    return "\n\n".join(part for part in (body, result.track_record) if part)


def main() -> int:
    from dotenv import load_dotenv

    from explainer.queries import SnowflakeRunner
    from loader.kafka_to_snowflake import connect

    load_dotenv()
    logging.basicConfig(format="%(message)s")        # failed attempts (warnings) show on stderr
    ap = argparse.ArgumentParser()
    ap.add_argument("alert_id")
    args = ap.parse_args()
    con = connect()
    try:
        result = explain(args.alert_id, SnowflakeRunner(con), make_client(), model_from_env(), policy_from_env())
    except AlertNotFound:
        sys.exit(f"no such alert: {args.alert_id}")
    finally:
        con.close()
    print(as_text(result))
    print("\nQueries used: " + ", ".join(f"{q.query}({q.rows} rows)" for q in result.queries))
    if result.status != "ok":
        print(f"WARNING: {result.status} {result.unbacked_numbers + result.reliability_claims or ''}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
