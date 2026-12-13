"""5.03 explain an alert (#110): OpenAI tool calling over the whitelisted queries, then the number check.

Run: python -m explainer.explain txn:<txn_id>        (or: make explain ALERT=txn:<txn_id>)
Needs OPENAI_API_KEY (+ optional OPENAI_MODEL) and SNOWFLAKE_* in .env.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from explainer.grounding import ungrounded
from explainer.queries import tool_schemas, validate

DEFAULT_MODEL = "gpt-4.1-mini"     # override with OPENAI_MODEL in .env
MAX_TOOL_ROUNDS = 6

SYSTEM = """You explain card-fraud alerts to a bank analyst, in plain English, 4-8 short sentences.
Rules (strict):
- Use ONLY numbers that appear in tool results. Never estimate, compute new numbers, or invent any. If you need a
  number you don't have, call a tool; if no tool has it, say it's not available.
- Start with the decision and its reason code(s). For EACH reason, quote the actual value from alert_detail that
  triggered it next to the rule's threshold (e.g. card_txns_10m vs "5 or more", travel_kmh vs 900 km/h,
  amount_ratio vs 5x). For velocity or card testing, also look at card_recent_txns.
- End with one line on how reliable that rule usually is (rule_track_record).
- You do NOT know whether the alert is really fraud. Never claim it is or isn't; say what the evidence shows.
- Call alert_detail first. Use rule_definitions to say what each reason code means."""


def explain(alert_id: str, run_query, client, model: str = DEFAULT_MODEL) -> dict:
    """-> {answer, ungrounded, queries}. `run_query(name, params)` runs a whitelisted query; `client` is an OpenAI client."""
    question = f"Explain alert {alert_id}."
    messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": question}]
    results, used = [], []
    for _ in range(MAX_TOOL_ROUNDS):
        resp = client.chat.completions.create(model=model, messages=messages, tools=tool_schemas(), temperature=0)
        msg = resp.choices[0].message
        if not msg.tool_calls:
            break
        messages.append({"role": "assistant", "content": msg.content or "",
                         "tool_calls": [{"id": t.id, "type": "function",
                                         "function": {"name": t.function.name, "arguments": t.function.arguments}}
                                        for t in msg.tool_calls]})
        for t in msg.tool_calls:
            try:
                params = validate(t.function.name, json.loads(t.function.arguments or "{}"))
                rows = run_query(t.function.name, params)
                used.append({"query": t.function.name, "params": params, "rows": len(rows)})
                results.append(rows)
                content = json.dumps(rows, default=str)
            except (ValueError, json.JSONDecodeError) as e:      # rejected by the whitelist: tell the model why
                content = json.dumps({"error": str(e)})
            messages.append({"role": "tool", "tool_call_id": t.id, "content": content})
    answer = (msg.content or "").strip()

    bad = ungrounded(answer, results, question)
    if bad:      # one retry: ask the model to remove what it can't support
        messages += [{"role": "assistant", "content": answer},
                     {"role": "user", "content": f"These numbers are not in any tool result: {', '.join(bad)}. "
                                                 "Rewrite the explanation without them."}]
        answer = (client.chat.completions.create(model=model, messages=messages, temperature=0)
                  .choices[0].message.content or "").strip()
        bad = ungrounded(answer, results, question)
    return {"answer": answer, "ungrounded": bad, "queries": used}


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
        print(f"WARNING: numbers not found in any query result: {out['ungrounded']}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
