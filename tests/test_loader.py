"""3.02 loader: file format, naming and resume logic (no Kafka, no Snowflake)."""

from __future__ import annotations

import gzip
import json

from loader.kafka_to_snowflake import TABLES, Message, copy_sql, export_topic, file_name, line
from streaming.schemas import TOPIC_RAW


def test_line_keeps_json_and_metadata():
    d = json.loads(line(Message(2, 41, "card_1", b'{"txn_id": "t1", "amount": 12.5}', 1_700_000_000_123)))
    assert d == {"partition": 2, "offset": 41, "key": "card_1", "timestamp_ms": 1_700_000_000_123,
                 "value": {"txn_id": "t1", "amount": 12.5}, "value_text": None}


def test_invalid_json_is_kept_as_text_not_dropped():
    d = json.loads(line(Message(0, 7, "card_x", b"not json", 0)))
    assert d["value"] is None and d["value_text"] == "not json"


def test_file_names_are_deterministic_and_sortable():
    assert file_name(TOPIC_RAW, 1, 0, 49_999) == "transactions.raw/p1_000000000000_000000049999.jsonl.gz"


def test_copy_targets_the_topics_table_and_folder():
    sql = copy_sql(TOPIC_RAW)
    assert f"RAW.{TABLES[TOPIC_RAW]}" in sql and f"@RAW.KAFKA_STAGE/{TOPIC_RAW}/" in sql and "METADATA$FILENAME" in sql


class FakeTP:
    def __init__(self, topic, partition, offset=None):
        self.topic, self.partition, self.offset = topic, partition, offset


class FakeMsg:
    def __init__(self, p, o):
        self.p, self.o = p, o

    def error(self):
        return None

    def key(self):
        return b"k"

    def value(self):
        return json.dumps({"n": self.o}).encode()

    def offset(self):
        return self.o

    def timestamp(self):
        return (1, 1000 + self.o)


class FakeConsumer:
    """2 partitions: p0 has offsets 0..9, p1 has 0..4."""
    ends = {0: 10, 1: 5}

    def list_topics(self, topic, timeout):
        class T:
            pass
        t = T()
        t.topics = {topic: T()}
        t.topics[topic].partitions = {0: None, 1: None}
        return t

    def get_watermark_offsets(self, tp, timeout):
        return 0, self.ends[tp.partition]

    def assign(self, tps):
        self.p, self.next = tps[0].partition, tps[0].offset

    def poll(self, timeout):
        m = FakeMsg(self.p, self.next)
        self.next += 1
        return m


def test_export_resumes_after_what_snowflake_has_and_chunks(tmp_path, monkeypatch):
    import sys
    import types
    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(TopicPartition=FakeTP))
    files = export_topic(FakeConsumer(), "t", resume={0: 5}, outbox=tmp_path, chunk=3)   # p0 has 0..5 already
    names = [f.name for f in files]
    assert names == ["p0_000000000006_000000000008.jsonl.gz", "p0_000000000009_000000000009.jsonl.gz",
                     "p1_000000000000_000000000002.jsonl.gz", "p1_000000000003_000000000004.jsonl.gz"]
    with gzip.open(files[0], "rt") as f:
        rows = [json.loads(x) for x in f]
    assert [r["offset"] for r in rows] == [6, 7, 8] and rows[0]["value"] == {"n": 6}


def test_nothing_new_means_no_files(tmp_path, monkeypatch):
    import sys
    import types
    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(TopicPartition=FakeTP))
    assert export_topic(FakeConsumer(), "t", resume={0: 9, 1: 4}, outbox=tmp_path) == []


def test_raw_sql_renders_four_tables():
    from loader.kafka_to_snowflake import RAW_SQL, TABLE_DDL
    sql = RAW_SQL.read_text().replace("{tables}", "\n".join(TABLE_DDL.format(table=t) for t in TABLES.values()))
    assert sql.count("CREATE TABLE IF NOT EXISTS RAW.KAFKA_") == 4 and "CREATE STAGE IF NOT EXISTS RAW.KAFKA_STAGE" in sql


def test_raw_statements_are_whole_create_statements():
    from loader.kafka_to_snowflake import raw_statements
    stmts = raw_statements()
    assert len(stmts) == 10 and all(s.startswith(("CREATE ", "ALTER ")) for s in stmts)
    # schema, format, stage, 4 topics, 2 app tables, 1 added column
    assert not any("--" in s for s in stmts)
