"""Evaluate streaming/rules.py against the labels, without Spark or Kafka (Stage 2, #68-#73).

Run: `python -m tests.rules_eval` (or `make rules-eval`).

Builds the dataset from the generator (same seed = the same txns Kafka holds), replays it
through the rules in *arrival* order (send_time, like the stream reads it), one txn per call,
then joins the labels to score each rule. Labels are used only here, after scoring.

`--scored` also reads `transactions.scored` from Kafka and compares the stream's codes with
this replay, txn by txn (parity: Spark plumbing vs the plain-Python rules).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import timedelta

from generator.entities import load_config
from generator.patterns import generate
from streaming import rules
from streaming.schemas import PATTERNS, TOPIC_SCORED
from streaming.settings import NORMS_PROFILE_DAYS

# Which fraud pattern each code is meant to catch (recall is measured against it)
TARGET = {rules.VELOCITY_BURST: "velocity_burst", rules.IMPOSSIBLE_TRAVEL: "impossible_travel",
          rules.AMOUNT_SPIKE: "amount_spike", rules.CARD_TESTING_CARD: "card_testing",
          rules.CARD_TESTING_MERCHANT: "card_testing", rules.CARD_TESTING_CASHOUT: "card_testing"}


def as_rule_input(txn: dict, event_time) -> dict:
    return {**txn, "event_time": event_time.timestamp()}


def mcc_norms(events) -> dict[str, float]:
    """Mean approved amount per mcc over the first NORMS_PROFILE_DAYS of event time: the same
    reference table score_stream.py builds (#73)."""
    start = min(e.event_time for e in events)
    cutoff = start + timedelta(days=NORMS_PROFILE_DAYS)
    sums: dict[str, list[float]] = defaultdict(lambda: [0.0, 0])
    for e in unique(events):
        if e.event_time < cutoff and e.txn["status"] == "approved":
            s = sums[e.txn["mcc"]]
            s[0] += e.txn["amount"]
            s[1] += 1
    return {mcc: round(s[0] / s[1], 2) for mcc, s in sums.items()}


def unique(events):
    """First copy of each txn_id, like the stream's dedupe (generate() makes none today)."""
    seen = set()
    for e in events:
        if e.txn["txn_id"] not in seen:
            seen.add(e.txn["txn_id"])
            yield e


def replay(events, norms) -> dict[str, list[str]]:
    """Codes per txn_id, scoring in arrival order, one txn at a time."""
    cust, merch, codes = {}, {}, {}
    for e in unique(events):   # Dataset.events is already in send order
        t = as_rule_input(e.txn, e.event_time)
        cust[t["customer_id"]], c = rules.score_customer(cust.get(t["customer_id"]), [t], norms)
        merch[t["merchant_id"]], m = rules.score_merchant(merch.get(t["merchant_id"]), [t])
        codes[t["txn_id"]] = c[t["txn_id"]] + m[t["txn_id"]]
    return codes


def report(events, labels, codes) -> None:
    pattern = {l["txn_id"]: l["fraud_pattern"] for l in labels}
    amount = {e.txn["txn_id"]: e.txn["amount"] for e in events}
    n_fraud = Counter(pattern.values())
    print(f"{len(codes):,} txns scored, {len(pattern):,} fraud ({len(pattern) / len(codes):.2%})\n")

    print(f"{'code':<22} {'flagged':>7} {'fraud':>6} {'legit':>6} {'precision':>9} {'recall of target':>17}")
    for code in rules.CODES:
        hit = [tid for tid, cs in codes.items() if code in cs]
        fraud = sum(tid in pattern for tid in hit)
        target = sum(pattern.get(tid) == TARGET[code] for tid in hit)
        print(f"{code:<22} {len(hit):>7,} {fraud:>6,} {len(hit) - fraud:>6,} {fraud / max(len(hit), 1):>9.2f} "
              f"{target / n_fraud[TARGET[code]]:>9.2f} {TARGET[code]}")

    print(f"\n{'alerts by severity':<22} {'alerts':>7} {'fraud':>6} {'legit':>6} {'precision':>9}")
    sev = {tid: rules.severity(cs) for tid, cs in codes.items()}
    for level in ("high", "medium"):
        hit = [tid for tid, s in sev.items() if s == level]
        fraud = sum(tid in pattern for tid in hit)
        print(f"{level:<22} {len(hit):>7,} {fraud:>6,} {len(hit) - fraud:>6,} {fraud / max(len(hit), 1):>9.2f}")

    print(f"\n{'pattern (any code)':<22} {'txns':>7} {'caught':>7} {'recall':>7} {'$ recall':>9}")
    for p in PATTERNS:
        ids = [tid for tid, pt in pattern.items() if pt == p]
        caught = [tid for tid in ids if codes.get(tid)]
        dollars = sum(amount[t] for t in ids)
        print(f"{p:<22} {len(ids):>7,} {len(caught):>7,} {len(caught) / len(ids):>7.2f} "
              f"{sum(amount[t] for t in caught) / dollars:>9.2f}")
    alerts = [tid for tid, cs in codes.items() if cs]
    fraud = sum(tid in pattern for tid in alerts)
    print(f"\nall alerts: {len(alerts):,}, precision {fraud / len(alerts):.2f}, "
          f"recall {fraud / len(pattern):.2f}, false-positive rate {(len(alerts) - fraud) / (len(codes) - len(pattern)):.4%}")


def read_scored() -> dict[str, list[str]]:
    """txn_id -> reason codes, from every message in transactions.scored (last copy wins)."""
    import os

    from confluent_kafka import Consumer, TopicPartition
    from dotenv import load_dotenv
    load_dotenv()
    c = Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                  "group.id": "rules-eval", "enable.auto.commit": False})
    parts = c.list_topics(TOPIC_SCORED, timeout=10).topics[TOPIC_SCORED].partitions
    tps = []
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC_SCORED, p), timeout=10)
        if hi > lo:
            tps.append(TopicPartition(TOPIC_SCORED, p, lo))
    ends = {tp.partition: c.get_watermark_offsets(tp, timeout=10)[1] for tp in tps}
    c.assign(tps)
    out, done = {}, set()
    while len(done) < len(tps):
        msg = c.poll(15.0)
        if msg is None:
            c.close()
            raise RuntimeError(f"{TOPIC_SCORED}: no message for 15 s before reaching the end offsets "
                               f"({len(out):,} read): a partial read would look like missing txns")
        if msg.error():
            raise RuntimeError(msg.error())
        v = json.loads(msg.value())
        out[v["txn_id"]] = v["reason_codes"]
        if msg.offset() + 1 >= ends[msg.partition()]:
            done.add(msg.partition())
    c.close()
    return out


def parity(events, codes, scored) -> bool:
    """Stream codes vs replay codes. Expected differences: only txns whose order differs, i.e.
    late txns and txns scored before a late one arrived (Spark sorts each micro-batch by event
    time; the replay sees one txn at a time)."""
    missing = [tid for tid in codes if tid not in scored]
    diff = [tid for tid in codes if tid in scored and sorted(codes[tid]) != sorted(scored[tid])]
    print(f"\nparity: {len(scored):,} scored by the stream, {len(missing):,} missing, "
          f"{len(diff):,} with different codes ({len(diff) / max(len(codes), 1):.3%})")
    by_code = Counter(c for tid in diff for c in set(codes[tid]) ^ set(scored[tid]))
    for code, n in by_code.most_common():
        print(f"  {code:<22} {n:,}")
    for tid in diff[:5]:
        print(f"  e.g. {tid}: replay {codes[tid]} vs stream {scored[tid]}")
    ok = not missing and len(diff) <= 0.001 * len(codes)
    print(f"{'PASS' if ok else 'FAIL'}  every txn scored, codes match the replay on >= 99.9% of txns")
    return ok


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--scored", action="store_true", help="also compare with transactions.scored in Kafka")
    ap.add_argument("--seed", type=int, help="another world: a held-out check, since thresholds were "
                                             "tuned on the config seed (42). Not with --scored")
    args = ap.parse_args(argv)
    cfg = load_config()
    if args.seed is not None:
        if args.scored:
            ap.error("--scored compares with Kafka, which holds the config seed's data")
        cfg["seed"] = args.seed
    print(f"seed {cfg['seed']}")
    ds = generate(cfg)
    norms = mcc_norms(ds.events)
    print("mcc norms:", norms)
    codes = replay(ds.events, norms)
    report(ds.events, ds.labels, codes)
    if args.scored:
        return 0 if parity(ds.events, codes, read_scored()) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
