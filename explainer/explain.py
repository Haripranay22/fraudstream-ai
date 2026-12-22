"""5.03 explain an alert (#110): OpenAI tool calling over the whitelisted queries, then the number check.
The model explains the evidence; the rule's track record is looked up and written by code (#123).

Run: python -m explainer.explain txn:<txn_id>        (or: make explain ALERT=txn:<txn_id>)
Needs OPENAI_API_KEY (+ optional OPENAI_MODEL) and SNOWFLAKE_* in .env.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from explainer.evidence import reasons_of
from explainer.grounding import reliability_claims, ungrounded
from explainer.queries import QUERIES, REASON_CODES, tool_schemas, validate

DEFAULT_MODEL = "gpt-4.1-mini"     # override with OPENAI_MODEL in .env
MAX_TOOL_ROUNDS = 6
CARD_HISTORY_RULES = {"VEL_5_IN_10M", "CARD_TEST_PROBE", "CARD_TEST_FOLLOWUP"}   # explained by the card's recent txns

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


def explain(alert_id: str, run_query, client, model: str = DEFAULT_MODEL) -> dict:
    """-> {answer, ungrounded, queries}. `run_query(name, params)` runs a whitelisted query; `client` is an OpenAI client."""
    question = f"Explain alert {alert_id}."
    used, cache = [], {}

    def fetch(name: str, params: dict) -> list[dict]:
        params = validate(name, params)
        key = (name, json.dumps(params, sort_keys=True))
        if key not in cache:              # same query twice in one explanation: run it once
            cache[key] = run_query(name, params)
            used.append({"query": name, "params": params, "rows": len(cache[key])})
        return cache[key]

    # Code looks up what every explanation needs: left to the model, it sometimes skipped a lookup and guessed (#123)
    detail = fetch("alert_detail", {"alert_id": alert_id})
    alert = detail[0] if detail else {}
    reasons = reasons_of(alert.get("reasons"))
    facts = {"alert_detail": detail}
    if reasons:
        facts["rule_definitions"] = [d for d in fetch("rule_definitions", {}) if d["reason"] in reasons]
    if CARD_HISTORY_RULES & set(reasons) and alert.get("card_id"):
        facts["card_recent_txns"] = fetch("card_recent_txns", {"card_id": alert["card_id"],
                                                               "until": str(alert["event_time"])})
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": f"{question}\n\nQuery results:\n{json.dumps(facts, default=str)}"}]

    def call_tool(name: str, arguments: str) -> str:
        try:
            if name in QUERIES and not QUERIES[name].model_tool:
                raise ValueError(f"{name} is not available to you")
            return json.dumps(fetch(name, json.loads(arguments or "{}")), default=str)
        except (ValueError, json.JSONDecodeError) as e:      # rejected by the whitelist: tell the model why
            return json.dumps({"error": str(e)})

    def ask() -> str:
        """Let the model call tools until it answers."""
        for _ in range(MAX_TOOL_ROUNDS):
            resp = client.chat.completions.create(model=model, messages=messages, tools=tool_schemas(), temperature=0)
            msg = resp.choices[0].message
            if not msg.tool_calls:
                return (msg.content or "").strip()
            messages.append({"role": "assistant", "content": msg.content or "",
                             "tool_calls": [{"id": t.id, "type": "function",
                                             "function": {"name": t.function.name, "arguments": t.function.arguments}}
                                            for t in msg.tool_calls]})
            for t in msg.tool_calls:
                messages.append({"role": "tool", "tool_call_id": t.id,
                                 "content": call_tool(t.function.name, t.function.arguments)})
        # still asking for tools after MAX_TOOL_ROUNDS: make it answer with what it has, no more tools
        messages.append({"role": "user", "content": "Stop calling tools. Answer now using only the results above."})
        msg = client.chat.completions.create(model=model, messages=messages, temperature=0).choices[0].message
        return (msg.content or "").strip()

    def problems(text: str) -> list[str]:
        if not text:
            return ["empty answer"]
        return (ungrounded(text, list(cache.values()), question)
                + [f'reliability claim by the AI: "{c}"' for c in reliability_claims(text)])

    answer = ask()
    bad = problems(answer)
    if bad:      # one retry, with tools: the model may look up what it was missing
        messages += [{"role": "assistant", "content": answer},
                     {"role": "user", "content": "Fix these and rewrite the whole explanation: " + "; ".join(bad) +
                                                 ". Use only numbers from tool results, and remove any sentence on how "
                                                 "reliable a rule is."}]
        answer = ask()
        bad = problems(answer)

    record = track_record(reasons, fetch)
    return {"answer": "\n\n".join(p for p in (answer, record) if p), "ungrounded": bad, "queries": used}


def main() -> int:
    from dotenv import load_dotenv
    from openai import OpenAI

    from explainer.queries import SnowflakeRunner
    from loader.kafka_to_snowflake import connect

    load_dotenv()
    ap = argparse.ArgumentParser()
    ap.add_argument("alert_id")
    args = ap.parse_args()
    if not os.environ.get("OPENAI_API_KEY"):
        sys.exit("missing OPENAI_API_KEY in .env")
    con = connect()
    try:
        out = explain(args.alert_id, SnowflakeRunner(con), OpenAI(), os.environ.get("OPENAI_MODEL", DEFAULT_MODEL))
    finally:
        con.close()
    print(out["answer"])
    print("\nQueries used: " + ", ".join(f"{q['query']}({q['rows']} rows)" for q in out["queries"]))
    if out["ungrounded"]:
        print(f"WARNING: could not verify: {out['ungrounded']}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
