"""1.14 consumer-check logic. No Kafka needed: messages come from the producer's schedule."""

import json
import zlib

import pytest

from generator.entities import load_config
from generator.patterns import generate
from generator.producer import build_schedule, encode
from streaming.schemas import TOPIC_LABELS, TOPIC_RAW
from tests.consume_check import Tally, checks, consume, expected_label_rate, expected_split, per_pattern


@pytest.fixture(scope="module")
def cfg():
    return load_config()


@pytest.fixture(scope="module")
def schedule(cfg):
    return build_schedule(generate(cfg))


def wire(schedule):
    """(topic, partition, key, value) as the consumer would see them; partition is stable per key."""
    return [(m.topic, zlib.crc32(m.key.encode()) % 3, m.key.encode(), encode(m.value)) for m in schedule]


def tally_of(msgs):
    t = Tally()
    for m in msgs:
        t.add(*m)
    return t


def failed(t, cfg):
    return {name for name, ok, _ in checks(t, cfg) if not ok}


@pytest.fixture(scope="module")
def msgs(schedule):
    return wire(schedule)


def test_clean_run_passes_every_check(msgs, cfg):
    t = tally_of(msgs)
    assert failed(t, cfg) == set()
    assert len(t.txns) == sum(m[0] == TOPIC_RAW for m in msgs)


def test_rerun_duplicates_are_dropped_not_counted(msgs, cfg):
    once, twice = tally_of(msgs), tally_of(msgs + msgs)    # a producer restart resends everything (#47)
    assert len(twice.txns) == len(once.txns) and len(twice.labels) == len(once.labels)
    assert twice.dups[TOPIC_RAW] == len(once.txns)
    assert failed(twice, cfg) == set()


def test_labels_read_before_their_txns_still_join(msgs, cfg):
    labels_first = [m for m in msgs if m[0] == TOPIC_LABELS] + [m for m in msgs if m[0] == TOPIC_RAW]
    assert failed(tally_of(labels_first), cfg) == set()


def test_a_label_field_in_raw_fails_the_schema_check(msgs, cfg):
    topic, p, key, value = next(m for m in msgs if m[0] == TOPIC_RAW)
    leaked = json.loads(value) | {"fraud_pattern": "velocity_burst"}
    t = tally_of(msgs + [(topic, p, key, encode(leaked))])
    assert "schema: exact fields, no labels in raw" in failed(t, cfg)


def test_not_json_fails_the_schema_check(msgs, cfg):
    t = tally_of(msgs + [(TOPIC_RAW, 0, b"c", b"{oops")])
    assert "schema: exact fields, no labels in raw" in failed(t, cfg)


def test_wrong_key_fails(msgs, cfg):
    topic, p, _, value = next(m for m in msgs if m[0] == TOPIC_RAW)
    t = tally_of([(topic, p, b"not-the-card", value)] + msgs)
    assert "keys: raw=card_id, labels=txn_id" in failed(t, cfg)


def test_card_on_two_partitions_fails(msgs, cfg):
    # what adding a partition does: the same card_id hashes somewhere new (1.15)
    topic, p, key, value = next(m for m in msgs if m[0] == TOPIC_RAW)
    t = tally_of(msgs + [(topic, (p + 1) % 3, key, value)])
    assert "each card on one partition" in failed(t, cfg)


def test_label_without_its_txn_fails(msgs, cfg):
    first_label = next(m for m in msgs if m[0] == TOPIC_LABELS)
    missing_txn = json.loads(first_label[3])["txn_id"]
    t = tally_of([m for m in msgs if not (m[0] == TOPIC_RAW and json.loads(m[3])["txn_id"] == missing_txn)])
    assert "every label has its txn" in failed(t, cfg)


def test_losing_half_the_labels_fails_the_rate_check(msgs, cfg):
    label_idx = [i for i, m in enumerate(msgs) if m[0] == TOPIC_LABELS]
    drop = set(label_idx[::2])
    t = tally_of([m for i, m in enumerate(msgs) if i not in drop])
    assert any(name.startswith("labeled rate") for name in failed(t, cfg))


def test_per_pattern_counts_match_the_labels(msgs):
    t = tally_of(msgs)
    rows = per_pattern(t)
    assert sum(r["txns"] for r in rows.values()) == len(t.labels)
    assert all(r["txns"] > 0 and r["attacks"] for r in rows.values())


def test_out_of_order_counts_late_events(msgs):
    t = tally_of(msgs)
    # ~2% of txns are sent late (#36); only some of them land after a later txn on the same card
    assert 0 < t.out_of_order < 0.02 * len(t.txns)


# ---- consume(): the read loop, against a fake consumer -------------------------------------------

class FakeTP:
    def __init__(self, topic, partition, offset=-1001):
        self.topic, self.partition, self.offset = topic, partition, offset


class FakeMsg:
    def __init__(self, topic, partition, offset, key, value):
        self._v = (topic, partition, offset, key, value)

    def error(self):
        return None

    def topic(self):
        return self._v[0]

    def partition(self):
        return self._v[1]

    def offset(self):
        return self._v[2]

    def key(self):
        return self._v[3]

    def value(self):
        return self._v[4]


class FakeConsumer:
    """One partition per topic. Messages per topic; `committed` = the group's saved offsets."""

    def __init__(self, logs, committed=None):
        self.logs = logs                       # topic -> list of (key, value)
        self.saved = committed or {}
        self.pos = {}
        self.polls = 0

    def subscribe(self, topics, on_assign, on_revoke=None, on_lost=None):
        self.topics = topics
        self.on_assign = on_assign

    def committed(self, partitions, timeout=None):
        return [FakeTP(p.topic, p.partition, self.saved.get(p.topic, -1001)) for p in partitions]

    def get_watermark_offsets(self, p, timeout=None):
        return 0, len(self.logs.get(p.topic, []))

    def assign(self, partitions):
        for p in partitions:   # like Kafka: -2 = beginning, -1001 (unset) = committed offset
            self.pos[p.topic] = 0 if p.offset == -2 else self.saved.get(p.topic, 0) if p.offset < 0 else p.offset

    def poll(self, timeout):
        self.polls += 1
        if not self.pos:
            self.on_assign(self, [FakeTP(t, 0) for t in self.topics])
            return None
        for topic, i in self.pos.items():
            if i < len(self.logs.get(topic, [])):
                self.pos[topic] = i + 1
                return FakeMsg(topic, 0, i, *self.logs[topic][i])
        return None


def logs_of(msgs):
    out = {}
    for topic, _, key, value in msgs:
        out.setdefault(topic, []).append((key, value))
    return out


def test_consume_reads_to_the_end_and_stops(msgs):
    t = Tally()
    assert consume(FakeConsumer(logs_of(msgs[:500])), t, resume=False)
    assert t.msgs.total() == 500


def test_resume_starts_from_committed_offsets(msgs):
    logs = logs_of(msgs[:500])
    t = Tally()
    assert consume(FakeConsumer(logs, committed={TOPIC_RAW: 100}), t, resume=True)
    assert t.msgs[TOPIC_RAW] == len(logs[TOPIC_RAW]) - 100


def test_empty_topics_finish_at_once():
    t = Tally()
    assert consume(FakeConsumer({}), t, resume=False)
    assert t.msgs.total() == 0


def test_slow_assignment_after_a_crash_is_waited_out(msgs):
    # 1.15: a killed member holds its partitions until its session times out (~45 s)
    clock = [0.0]

    class SlowJoin(FakeConsumer):
        def poll(self, timeout):
            clock[0] += 5                          # each empty poll = 5 s
            if not self.pos and clock[0] < 45:
                return None
            return super().poll(timeout)

    t = Tally()
    assert consume(SlowJoin(logs_of(msgs[:50])), t, resume=False, idle_timeout_s=15,
                   assign_timeout_s=60, now=lambda: clock[0])
    assert t.msgs.total() == 50


def test_no_assignment_at_all_returns_false():
    class NeverJoins(FakeConsumer):
        def poll(self, timeout):
            return None

    ticks = iter(range(0, 10_000, 5))
    assert not consume(NeverJoins({}), Tally(), resume=False, assign_timeout_s=60, now=lambda: next(ticks))


def test_stall_before_the_end_returns_false(msgs):
    class Stuck(FakeConsumer):
        def get_watermark_offsets(self, p, timeout=None):
            return 0, len(self.logs.get(p.topic, [])) + 1    # end offset never reached

    ticks = iter(range(0, 10_000, 5))
    assert not consume(Stuck(logs_of(msgs[:50])), Tally(), resume=False,
                       idle_timeout_s=15, now=lambda: next(ticks))


# ---- review fixes (1.17) ----------------------------------------------------------------------

def test_a_forbidden_field_fails_even_if_the_shared_schema_had_it(msgs, cfg, monkeypatch):
    # if someone added a label field to RAW_FIELDS, producer + consumer would agree; this list doesn't
    import tests.consume_check as cc
    topic, p, key, value = next(m for m in msgs if m[0] == TOPIC_RAW)
    leaked = json.loads(value) | {"attack_id": "a1"}
    monkeypatch.setattr(cc, "RAW_FIELDS", cc.RAW_FIELDS + ("attack_id",))
    t = tally_of(msgs + [(topic, p, key, encode(leaked))])
    assert "schema: exact fields, no labels in raw" in failed(t, cfg)


@pytest.mark.parametrize("field, bad", [("event_time", "yesterday"), ("amount", "12.50"), ("status", "fraud")])
def test_bad_values_are_schema_problems_not_crashes(msgs, cfg, field, bad):
    topic, p, key, value = next(m for m in msgs if m[0] == TOPIC_RAW)
    rec = json.loads(value) | {field: bad, "txn_id": "new-id"}
    t = tally_of(msgs + [(topic, p, key, encode(rec))])
    assert "schema: exact fields, no labels in raw" in failed(t, cfg)


def test_missing_pattern_fails_the_split_check(msgs, cfg):
    no_testing = [m for m in msgs if not (m[0] == TOPIC_LABELS and b"card_testing" in m[3])]
    assert any(name.startswith("attack split") for name in failed(tally_of(no_testing), cfg))


def test_too_much_fraud_fails_the_rate_check(msgs, cfg):
    legit = [m for m in msgs if m[0] == TOPIC_RAW]
    t = tally_of(msgs)
    for txn_id in list(t.txns)[: len(legit) // 2]:   # drop half the txns, keep every fraud one
        if txn_id not in t.labels:
            del t.txns[txn_id]
    assert any(name.startswith("labeled rate") for name in failed(t, cfg))


def test_rebalance_mid_run_fails_instead_of_rewinding(msgs):
    class Rebalancing(FakeConsumer):
        def poll(self, timeout):
            msg = super().poll(timeout)
            if msg is not None and msg.offset() == 10:      # someone joins the group
                self.on_assign(self, [FakeTP(t, 0) for t in self.topics])
            return msg

    t = Tally()
    assert not consume(Rebalancing(logs_of(msgs[:200])), t, resume=False)
    assert t.dups[TOPIC_RAW] == 0      # no silent re-read


def test_resume_without_committed_offsets_reads_everything(msgs):
    t = Tally()
    assert consume(FakeConsumer(logs_of(msgs[:300])), t, resume=True)
    assert t.msgs.total() == 300


# ---- main(): when it commits ------------------------------------------------------------------

class CommitSpy(FakeConsumer):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.calls = []

    def commit(self, asynchronous=True):
        self.calls.append("commit")

    def close(self):
        self.calls.append("close")


def run_main(monkeypatch, consumer, argv=()):
    import tests.consume_check as cc
    monkeypatch.setattr(cc, "make_consumer", lambda bootstrap: consumer)
    return cc.main(list(argv))


def test_main_commits_after_a_passing_check_then_closes(monkeypatch, msgs):
    spy = CommitSpy(logs_of(msgs))
    assert run_main(monkeypatch, spy) == 0
    assert spy.calls == ["commit", "close"]


def test_main_does_not_commit_when_a_check_fails(monkeypatch, msgs):
    spy = CommitSpy(logs_of([m for m in msgs if m[0] == TOPIC_RAW]))   # no labels at all
    assert run_main(monkeypatch, spy) == 1
    assert spy.calls == ["close"]


def test_main_does_not_commit_on_ctrl_c(monkeypatch, msgs):
    class Interrupted(CommitSpy):
        def poll(self, timeout):
            raise KeyboardInterrupt

    spy = Interrupted(logs_of(msgs[:10]))
    assert run_main(monkeypatch, spy) == 130
    assert spy.calls == ["close"]


def test_main_resume_skips_whole_topic_checks(monkeypatch, msgs, capsys):
    spy = CommitSpy(logs_of([m for m in msgs[:100] if m[0] == TOPIC_RAW]))   # would fail the checks
    assert run_main(monkeypatch, spy, ["--resume"]) == 0
    assert "PASS" not in capsys.readouterr().out and spy.calls == ["commit", "close"]


def test_expected_label_rate_adds_false_labels_and_drops_unreported():
    c = {"fraud": {"target_share": 0.02}, "traffic": {"decline_rate": 0.0},
         "labels": {"unreported_attack_share": 0.5, "false_label_share": 0.01}}
    assert expected_label_rate(c) == pytest.approx(0.02 * 0.5 + 0.98 * 0.01)


def test_expected_split_moves_toward_the_false_label_patterns():
    c = {"fraud": {"target_share": 0.0, "split": {"a": 0.5, "b": 0.5}}, "traffic": {"decline_rate": 0.0},
         "labels": {"false_label_share": 0.01, "false_label_patterns": {"a": 1.0}}}
    # 10,000 txns -> 100 false labels (all "a") + 100 real attacks split 50/50
    assert expected_split(c, 10_000, 200) == pytest.approx({"a": 0.75, "b": 0.25})
