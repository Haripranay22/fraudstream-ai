"""Read transactions.raw + fraud.labels back from Kafka and check them (1.14).

Run `python -m tests.consume_check` after a producer run.

Consumer group `consume-check`, manual commit (#51):
- Default: read both topics from the beginning to the end, join labels to txns on
  txn_id, print counts + fraud rate per pattern, run the checks, THEN commit.
  A crash before the commit leaves the group's offsets where they were; the next
  run simply reads again (at-least-once, the same model as the producer, #47).
- `--resume`: start from the group's committed offsets instead. Prints counts for
  the new messages only; the whole-topic checks are skipped (they need everything).

Run one copy at a time: two copies in the same group split the partitions,
and each would see only part of the data.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from generator.clock import parse_utc
from generator.entities import load_config
from streaming.schemas import LABEL_FIELDS, PATTERNS, RAW_FIELDS, TOPIC_LABELS, TOPIC_RAW

GROUP_ID = "consume-check"
RATE_TOLERANCE = 0.20      # overall fraud rate within ±20% of fraud.target_share (#52)
SPLIT_TOLERANCE = 0.08     # each pattern's share of attacks within ±8 points of fraud.split (#52)
IDLE_TIMEOUT_S = 15.0      # no message for this long before reaching the end = something is wrong
# A crashed member keeps its partitions until its session times out (45 s default),
# so joining the group right after a crash can take that long (1.15)
ASSIGN_TIMEOUT_S = 60.0
MAX_EXAMPLES = 5           # problems printed per check
# Hard-coded, not derived from RAW_FIELDS: if someone adds a label field to the shared
# schema, producer and consumer would agree with each other and only this catches it
FORBIDDEN_IN_RAW = {"is_fraud", "fraud_pattern", "attack_id", "attack_seq", "label_time",
                    "kind", "scheduled_send_time"}
STATUSES = {"approved", "declined"}


@dataclass
class Tally:
    """Everything the report needs, fed one message at a time (testable without Kafka)."""
    msgs: Counter = field(default_factory=Counter)            # topic -> messages read (incl. duplicates)
    txns: dict[str, dict] = field(default_factory=dict)       # txn_id -> first copy
    labels: dict[str, dict] = field(default_factory=dict)     # txn_id -> first copy
    dups: Counter = field(default_factory=Counter)            # topic -> repeated txn_ids (#47)
    problems: defaultdict = field(default_factory=lambda: defaultdict(list))   # check -> examples
    partition_of_card: dict[str, int] = field(default_factory=dict)
    latest_event: dict[str, object] = field(default_factory=dict)   # card_id -> latest event_time read
    out_of_order: int = 0     # txns read after a later txn on the same card (late events, #36)

    def add(self, topic: str, partition: int, key: bytes | None, value: bytes | None) -> None:
        self.msgs[topic] += 1
        try:
            rec = json.loads(value)
        except (TypeError, ValueError):
            self.problems["schema"].append(f"{topic} p{partition}: not JSON: {value!r:.60}")
            return
        if topic == TOPIC_RAW:
            self._add_txn(partition, key, rec)
        elif topic == TOPIC_LABELS:
            self._add_label(key, rec)

    def _add_txn(self, partition: int, key: bytes | None, rec: dict) -> None:
        if isinstance(rec, dict) and FORBIDDEN_IN_RAW & set(rec):
            self.problems["schema"].append(f"label field in raw: {sorted(FORBIDDEN_IN_RAW & set(rec))}")
            return
        if not isinstance(rec, dict) or set(rec) != set(RAW_FIELDS) or rec["status"] not in STATUSES:
            # an extra field here could be a label leaking into the scoring stream (#2, #41)
            extra = sorted(set(rec) - set(RAW_FIELDS)) if isinstance(rec, dict) else "?"
            self.problems["schema"].append(f"raw txn with wrong fields (extra: {extra}): {rec!r:.80}")
            return
        try:
            t = parse_utc(rec["event_time"])
            if not isinstance(rec["amount"], (int, float)):
                raise TypeError("amount")
        except (TypeError, ValueError, AttributeError):
            self.problems["schema"].append(f"raw txn with a bad value: {rec!r:.80}")
            return
        txn_id, card = rec["txn_id"], rec["card_id"]
        if key is None or key.decode(errors="replace") != card:
            self.problems["keys"].append(f"raw {txn_id}: key {key!r} != card_id {card}")
        # same card on two partitions = per-card order is gone (#18)
        first = self.partition_of_card.setdefault(card, partition)
        if first != partition:
            self.problems["partitions"].append(f"card {card} on p{first} and p{partition}")
        if txn_id in self.txns:
            self.dups[TOPIC_RAW] += 1
            return
        self.txns[txn_id] = rec
        if card in self.latest_event and t < self.latest_event[card]:
            self.out_of_order += 1
        else:
            self.latest_event[card] = t

    def _add_label(self, key: bytes | None, rec: dict) -> None:
        if not isinstance(rec, dict) or set(rec) != set(LABEL_FIELDS) or str(rec["fraud_pattern"]) not in PATTERNS:
            self.problems["schema"].append(f"bad label: {rec!r:.80}")
            return
        if key is None or key.decode(errors="replace") != rec["txn_id"]:
            self.problems["keys"].append(f"label {rec['txn_id']}: key {key!r} != txn_id")
        if rec["txn_id"] in self.labels:
            self.dups[TOPIC_LABELS] += 1
            return
        self.labels[rec["txn_id"]] = rec


def per_pattern(t: Tally) -> dict[str, dict]:
    """Labels joined to their txns on txn_id. Labels without a txn are skipped here (see checks)."""
    out = {p: {"txns": 0, "attacks": set(), "declined": 0, "amount": 0.0} for p in PATTERNS}
    for txn_id, label in t.labels.items():
        txn = t.txns.get(txn_id)
        if txn is None:
            continue
        row = out[label["fraud_pattern"]]
        row["txns"] += 1
        row["attacks"].add(label["attack_id"])
        row["declined"] += txn["status"] == "declined"
        row["amount"] += txn["amount"]
    return out


def expected_label_rate(cfg: dict) -> float:
    """Share of txns with a label once label noise is in (#116): reported fraud + false labels on approved legit."""
    fraud, lc = cfg["fraud"]["target_share"], cfg["labels"]
    approved_legit = (1 - fraud) * (1 - cfg["traffic"]["decline_rate"])
    return fraud * (1 - lc["unreported_attack_share"]) + approved_legit * lc["false_label_share"]


def expected_split(cfg: dict, n_txns: int, n_attacks: int) -> dict[str, float]:
    """Each pattern's expected share of label attack_ids: real attacks by fraud.split, plus the one-txn
    false labels (#117), which only use labels.false_label_patterns."""
    split, lc = cfg["fraud"]["split"], cfg["labels"]
    fl = lc["false_label_patterns"]
    n_false = min(n_txns * (1 - cfg["fraud"]["target_share"]) * (1 - cfg["traffic"]["decline_rate"])
                  * lc["false_label_share"], n_attacks)
    n_real = n_attacks - n_false
    total_fl = sum(fl.values())
    return {p: (split[p] * n_real + n_false * fl.get(p, 0) / total_fl) / n_attacks if n_attacks else split[p]
            for p in split}


def checks(t: Tally, cfg: dict) -> list[tuple[str, bool, str]]:
    """(name, passed, detail) for every whole-topic check."""
    fc = cfg["fraud"]
    rows = per_pattern(t)
    n_txns, n_fraud = len(t.txns), sum(r["txns"] for r in rows.values())
    orphans = [i for i in t.labels if i not in t.txns]
    rate = n_fraud / n_txns if n_txns else 0.0
    target = expected_label_rate(cfg)
    n_attacks = sum(len(r["attacks"]) for r in rows.values())
    want = expected_split(cfg, n_txns, n_attacks)
    split_off = {p: len(rows[p]["attacks"]) / n_attacks - want[p] for p in PATTERNS} if n_attacks else {}

    def ex(name: str) -> str:
        found = t.problems[name]
        return f"{len(found)} found, e.g. {found[:MAX_EXAMPLES]}" if found else "ok"

    return [
        ("data read", n_txns > 0 and len(t.labels) > 0, f"{n_txns:,} txns, {len(t.labels):,} labels"),
        ("schema: exact fields, no labels in raw", not t.problems["schema"], ex("schema")),
        ("keys: raw=card_id, labels=txn_id", not t.problems["keys"], ex("keys")),
        ("each card on one partition", not t.problems["partitions"], ex("partitions")),
        ("every label has its txn", not orphans, f"{len(orphans)} orphans, e.g. {orphans[:MAX_EXAMPLES]}"
                                                  if orphans else "ok"),
        (f"labeled rate {target:.2%} +/- {RATE_TOLERANCE:.0%}", abs(rate - target) <= target * RATE_TOLERANCE,
         f"{rate:.3%}"),
        (f"attack split +/- {SPLIT_TOLERANCE:.0%} points",
         bool(split_off) and all(abs(d) <= SPLIT_TOLERANCE for d in split_off.values()),
         ", ".join(f"{p} {d:+.3f}" for p, d in split_off.items()) or "no attacks"),
    ]


def report(t: Tally, cfg: dict) -> list[str]:
    rows = per_pattern(t)
    n_txns = len(t.txns)
    n_attacks = sum(len(r["attacks"]) for r in rows.values()) or 1
    lines = [
        f"read: {t.msgs[TOPIC_RAW]:,} raw msgs, {t.msgs[TOPIC_LABELS]:,} label msgs",
        f"unique: {n_txns:,} txns, {len(t.labels):,} labels | duplicates dropped: "
        f"raw {t.dups[TOPIC_RAW]:,}, labels {t.dups[TOPIC_LABELS]:,}",
        f"out of order per card (read after a later txn, by event_time): {t.out_of_order:,}"
        f" ({t.out_of_order / n_txns:.2%})" if n_txns else "out of order per card: 0",
        "",
        f"{'pattern':<18}{'attacks':>8}{'split':>8}{'cfg':>6}{'txns':>7}{'% of all':>10}{'declined':>10}{'$ total':>12}",
    ]
    for p in PATTERNS:
        r = rows[p]
        lines.append(f"{p:<18}{len(r['attacks']):>8}{len(r['attacks']) / n_attacks:>8.1%}"
                     f"{cfg['fraud']['split'][p]:>6.0%}{r['txns']:>7}"
                     f"{r['txns'] / n_txns if n_txns else 0:>10.3%}"
                     f"{r['declined'] / r['txns'] if r['txns'] else 0:>10.0%}{r['amount']:>12,.2f}")
    total = sum(r["txns"] for r in rows.values())
    lines.append(f"{'all fraud':<18}{n_attacks if total else 0:>8}{'':>14}{total:>7}"
                 f"{total / n_txns if n_txns else 0:>10.3%}")
    return lines


def consume(consumer, tally: Tally, resume: bool, idle_timeout_s: float = IDLE_TIMEOUT_S,
            assign_timeout_s: float = ASSIGN_TIMEOUT_S, now=time.monotonic) -> bool:
    """Read until every assigned partition reaches its end offset (as of assignment).
    Returns False if it stalled before the end, or if a rebalance moved partitions mid-run."""
    from confluent_kafka import OFFSET_BEGINNING

    remaining: dict[tuple[str, int], int] = {}   # (topic, partition) -> end offset still to reach
    assigned = rebalanced = False

    def on_assign(c, partitions):
        nonlocal assigned, rebalanced
        if assigned:
            # a 2nd assignment means another member joined or we lost the group: this run no
            # longer sees every message exactly once, so don't rewind again; just fail the run
            rebalanced = True
            c.assign(partitions)
            return
        committed = {(p.topic, p.partition): p.offset for p in c.committed(partitions, timeout=10)}
        for p in partitions:
            low, high = c.get_watermark_offsets(p, timeout=10)
            start = committed[(p.topic, p.partition)] if resume else low
            if start < 0:              # no committed offset yet
                start = low
            if not resume:
                p.offset = OFFSET_BEGINNING
            if start < high:
                remaining[(p.topic, p.partition)] = high
        c.assign(partitions)
        assigned = True

    def on_lost(c, partitions):
        nonlocal rebalanced
        rebalanced = True

    consumer.subscribe([TOPIC_RAW, TOPIC_LABELS], on_assign=on_assign, on_revoke=on_lost, on_lost=on_lost)
    started = last_msg = now()
    while (not assigned or remaining) and not rebalanced:
        msg = consumer.poll(1.0)
        if msg is None:
            if not assigned:
                if now() - started > assign_timeout_s:
                    print(f"No partitions assigned after {assign_timeout_s:.0f}s. Is another "
                          f"{GROUP_ID} consumer running?", file=sys.stderr)
                    return False
                last_msg = now()   # the idle clock starts once partitions are ours
            elif now() - last_msg > idle_timeout_s:
                print(f"Stalled: nothing new for {idle_timeout_s:.0f}s, still waiting on {remaining}",
                      file=sys.stderr)
                return False
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}", file=sys.stderr)
            continue
        last_msg = now()
        tally.add(msg.topic(), msg.partition(), msg.key(), msg.value())
        tp = (msg.topic(), msg.partition())
        if tp in remaining and msg.offset() + 1 >= remaining[tp]:
            del remaining[tp]
    if rebalanced:
        print("Rebalance during the run (another consumer in the group?): results incomplete.",
              file=sys.stderr)
    return not rebalanced


def make_consumer(bootstrap: str):
    from confluent_kafka import Consumer
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,      # #51: commit only after the report is done
        "auto.offset.reset": "earliest",
    })


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read raw + labels back from Kafka and check them.")
    parser.add_argument("--resume", action="store_true",
                        help="start from the group's committed offsets; skip whole-topic checks")
    args = parser.parse_args(argv)

    from dotenv import load_dotenv
    load_dotenv()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    consumer = make_consumer(bootstrap)
    try:   # always close: a clean close leaves the group now, not after the 45 s session timeout
        return _run(consumer, args.resume)
    except KeyboardInterrupt:
        print("\nInterrupted before commit: nothing committed.")   # offsets stay where they were
        return 130
    finally:
        consumer.close()


def _run(consumer, resume: bool) -> int:
    tally = Tally()
    complete = consume(consumer, tally, resume)
    cfg = load_config()
    print("\n".join(report(tally, cfg)))
    ok = complete
    if not resume:
        print()
        for name, passed, detail in checks(tally, cfg):
            print(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}")
            ok &= passed

    # #51: commit after the report, and only if it passed: a crash or a failed check means
    # the next --resume re-reads, never skips the data that needs a look
    status = "nothing committed"
    if ok and tally.msgs.total():
        from confluent_kafka import KafkaException
        try:
            consumer.commit(asynchronous=False)
            status = f"committed offsets for group {GROUP_ID}"
        except KafkaException as exc:   # e.g. a rebalance in the middle of the commit
            ok, status = False, f"commit failed: {exc}"
    print(f"\n{'OK' if ok else 'CHECKS FAILED'} | {status}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
