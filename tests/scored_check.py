"""2.06 check: read transactions.scored + alerts back and check the output contract (make check-scored).

No consumer group, nothing committed: it assigns every partition and reads from the start to the current end.
At-least-once (#87): duplicates are counted and reported, not failed; the checks run on unique ids.
Exit 0 = all checks pass.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter, defaultdict

from streaming.rules_core import ACTION_RANK, ALLOW
from streaming.schemas import (ALERT_FIELDS, ALERT_TYPES, LABEL_FIELDS, RAW_FIELDS, SCORED_FIELDS, TOPIC_ALERTS,
                               TOPIC_RAW, TOPIC_SCORED)


def read_topic(bootstrap: str, topic: str) -> list[tuple[int, str | None, dict | None]]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "scored-check-unused", "enable.auto.commit": False})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        out = []
        for p in parts:
            low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if high <= low:
                continue
            c.assign([TopicPartition(topic, p, low)])
            while True:
                msg = c.poll(5.0)
                if msg is None:
                    raise RuntimeError(f"{topic}[{p}] stalled before offset {high}")
                if msg.error():
                    continue
                key = msg.key().decode() if msg.key() else None
                try:
                    value = json.loads(msg.value())
                except ValueError:
                    value = None              # malformed raw message (ingest quarantines it)
                out.append((p, key, value))
                if msg.offset() + 1 >= high:
                    break
        return out
    finally:
        c.close()


def checks(raw: list, scored: list, alerts: list) -> list[tuple[str, bool, str]]:
    """Contract checks on unique ids. Raw may hold quarantined / too-late messages that are never scored."""
    raw_ids = {v.get("txn_id") for _, _, v in raw if isinstance(v, dict)}
    by_txn = {v["txn_id"]: v for _, _, v in scored}                  # first copy wins (#87)
    by_alert = {v["alert_id"]: v for _, _, v in alerts}
    card_parts = defaultdict(set)
    for p, k, _ in scored:
        card_parts[k].add(p)
    actions = Counter(v["action"] for v in by_txn.values())
    txn_alerts = {a["txn_id"]: a for a in by_alert.values() if a["alert_type"] == "txn"}
    merchant_alerts = [a for a in by_alert.values() if a["alert_type"] == "merchant"]
    non_allow = {t for t, v in by_txn.items() if v["action"] != ALLOW}
    leaked = set(LABEL_FIELDS) - set(RAW_FIELDS)
    return [
        ("every scored txn is a raw txn", by_txn.keys() <= raw_ids,
         f"{len(by_txn):,} scored, {len(raw_ids - by_txn.keys()):,} raw not scored (quarantined / too late)"),
        ("scored schema exact, no label fields",
         all(tuple(v) == SCORED_FIELDS for v in by_txn.values()) and not any(leaked & set(v) for v in by_txn.values()), "ok"),
        ("scored key = card_id", all(k == v["card_id"] for _, k, v in scored), "ok"),
        ("each card on one partition", all(len(ps) == 1 for ps in card_parts.values()), "ok"),
        ("actions valid, allow <=> no reasons",
         set(actions) <= set(ACTION_RANK) and all((v["action"] == ALLOW) == (not v["reasons"]) for v in by_txn.values()),
         dict(actions)),
        ("alert schema exact, known types",
         all(tuple(a) == ALERT_FIELDS and a["alert_type"] in ALERT_TYPES for a in by_alert.values()), "ok"),
        ("alert key = entity_id", all(k == a["entity_id"] for _, k, a in alerts), "ok"),
        ("txn alerts = non-allow scored txns", txn_alerts.keys() == non_allow,
         f"{len(txn_alerts):,} vs {len(non_allow):,}"),
        ("txn alerts match their scored txn (card, action, reasons)",
         all(by_txn[t]["card_id"] == a["card_id"] and by_txn[t]["action"] == a["action"]
             and by_txn[t]["reasons"] == a["reasons"] for t, a in txn_alerts.items() if t in by_txn), "ok"),
        ("merchant alerts point at a raw txn", all(a["txn_id"] in raw_ids for a in merchant_alerts),
         f"{len(merchant_alerts)} merchant alerts"),
    ]


def main() -> int:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    raw = read_topic(bootstrap, TOPIC_RAW)
    scored = read_topic(bootstrap, TOPIC_SCORED)
    alerts = read_topic(bootstrap, TOPIC_ALERTS)
    types = Counter(a["alert_type"] for a in {a["alert_id"]: a for _, _, a in alerts}.values())
    print(f"{TOPIC_SCORED}: {len(scored):,} msgs ({len(scored) - len({v['txn_id'] for *_, v in scored}):,} duplicates)")
    print(f"{TOPIC_ALERTS}: {len(alerts):,} msgs ({len(alerts) - len({v['alert_id'] for *_, v in alerts}):,} duplicates), "
          f"by type {dict(types)}\n")
    results = checks(raw, scored, alerts)
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
