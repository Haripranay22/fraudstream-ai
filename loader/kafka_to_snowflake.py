"""3.02 Kafka -> Snowflake loader (#99-#101). Run on the machine that runs Kafka:
  python -m loader.kafka_to_snowflake            (all 4 topics, everything new since the last load)
  python -m loader.kafka_to_snowflake --dry-run  (export files only, no Snowflake)

Per topic and partition:
  1. resume point = MAX(kafka_offset) already in Snowflake + 1 (the warehouse is the source of truth, no local state)
  2. read Kafka up to the end offset seen at start, in chunks -> gzip JSON-lines files named by offset range
  3. PUT each file to @RAW.KAFKA_STAGE/<topic>/ (never overwrites), then COPY INTO the topic's raw table
Re-running is safe: a range already loaded is not exported again; a file PUT but not loaded (crash) gets the same
name next time and COPY loads it once (Snowflake remembers loaded files for 64 days).
Credentials come from .env / environment (SNOWFLAKE_*), never from code.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path

from streaming.schemas import TOPIC_ALERTS, TOPIC_LABELS, TOPIC_RAW, TOPIC_SCORED

TABLES = {TOPIC_RAW: "KAFKA_TRANSACTIONS", TOPIC_LABELS: "KAFKA_LABELS",
          TOPIC_SCORED: "KAFKA_SCORED", TOPIC_ALERTS: "KAFKA_ALERTS"}
CHUNK = 50_000                       # messages per file
OUTBOX = Path("data/outbox")
RAW_SQL = Path(__file__).resolve().parent.parent / "snowflake" / "raw.sql"

TABLE_DDL = """CREATE TABLE IF NOT EXISTS RAW.{table} (
  RECORD          VARIANT,         -- the message value as JSON (NULL if it wasn't valid JSON)
  RECORD_TEXT     STRING,          -- the raw value when it wasn't valid JSON (kept, never dropped)
  KAFKA_KEY       STRING,
  KAFKA_PARTITION INTEGER,
  KAFKA_OFFSET    INTEGER,
  KAFKA_TS        TIMESTAMP_NTZ,   -- Kafka record timestamp (UTC): when it reached Kafka, not event time
  SOURCE_FILE     STRING,
  LOADED_AT       TIMESTAMP_LTZ
);"""


@dataclass(frozen=True)
class Message:
    partition: int
    offset: int
    key: str | None
    value: bytes | None
    timestamp_ms: int


def line(m: Message) -> str:
    """One Kafka message -> one JSON line. Invalid JSON is kept as text, not dropped (quarantine happens in dbt)."""
    text = m.value.decode("utf-8", errors="replace") if m.value is not None else None
    try:
        value = json.loads(text) if text is not None else None
        value_text = None
    except ValueError:
        value, value_text = None, text
    return json.dumps({"partition": m.partition, "offset": m.offset, "key": m.key, "timestamp_ms": m.timestamp_ms,
                       "value": value, "value_text": value_text}, separators=(",", ":"))


def file_name(topic: str, partition: int, first: int, last: int) -> str:
    """Deterministic: the same offset range always gets the same name (one half of re-run safety: COPY INTO skips
    files it already loaded, for 64 days; a chunk cut at a different offset gets a new name and loads again)."""
    return f"{topic}/p{partition}_{first:012d}_{last:012d}.jsonl.gz"


def write_chunk(outbox: Path, topic: str, msgs: list[Message]) -> Path:
    path = outbox / file_name(topic, msgs[0].partition, msgs[0].offset, msgs[-1].offset)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for m in msgs:
            f.write(line(m) + "\n")
    return path


def copy_sql(topic: str) -> str:
    table = TABLES[topic]
    return f"""COPY INTO RAW.{table} (RECORD, RECORD_TEXT, KAFKA_KEY, KAFKA_PARTITION, KAFKA_OFFSET, KAFKA_TS,
                          SOURCE_FILE, LOADED_AT)
FROM (SELECT $1:value, $1:value_text::STRING, $1:key::STRING, $1:partition::INTEGER, $1:offset::INTEGER,
             TO_TIMESTAMP_NTZ($1:timestamp_ms::INTEGER, 3), METADATA$FILENAME, CURRENT_TIMESTAMP()
      FROM @RAW.KAFKA_STAGE/{topic}/)
PATTERN = '.*p[0-9]+_[0-9]+_[0-9]+[.]jsonl[.]gz'
ON_ERROR = ABORT_STATEMENT"""


def export_topic(consumer, topic: str, resume: dict[int, int], outbox: Path, chunk: int = CHUNK) -> list[Path]:
    """Read each partition from its resume offset to the end offset seen now; write chunk files."""
    from confluent_kafka import TopicPartition

    files: list[Path] = []
    parts = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    for p in sorted(parts):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        start = max(low, resume.get(p, -1) + 1)
        if start >= high:
            continue
        consumer.assign([TopicPartition(topic, p, start)])
        batch: list[Message] = []
        first = True
        while True:
            msg = consumer.poll(10.0)
            if msg is None:
                raise RuntimeError(f"{topic}[{p}] stalled before offset {high}")
            if msg.error():
                continue
            if first and msg.offset() > start:   # retention deleted them before we loaded them: say so, loudly
                print(f"WARNING {topic}[{p}]: offsets {start}-{msg.offset() - 1} expired in Kafka before loading "
                      f"({msg.offset() - start:,} messages lost). Load more often than the topic's retention (#20).")
            first = False
            key = msg.key().decode() if msg.key() else None
            batch.append(Message(p, msg.offset(), key, msg.value(), msg.timestamp()[1]))
            last = msg.offset() + 1 >= high
            if len(batch) >= chunk or last:
                files.append(write_chunk(outbox, topic, batch))
                batch = []
            if last:
                break
    return files


def connect():
    import snowflake.connector
    from dotenv import load_dotenv

    load_dotenv()
    need = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    missing = [k for k in need if not os.environ.get(k)]
    if missing:
        sys.exit(f"missing {missing} in .env (see .env.example)")
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], role=os.environ.get("SNOWFLAKE_ROLE", "FRAUDSTREAM_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "FRAUDSTREAM_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "FRAUDSTREAM"), schema="RAW")


def raw_statements() -> list[str]:
    """raw.sql + the table DDL as single statements. Comments are removed BEFORE splitting on ';'
    (a ';' inside a comment once split a comment into a bogus statement)."""
    tables = "\n".join(TABLE_DDL.format(table=t) for t in TABLES.values())
    text = RAW_SQL.read_text().replace("{tables}", tables)
    lines = [l.split("--", 1)[0].rstrip() for l in text.splitlines()]   # our SQL has no '--' inside strings
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def ensure_raw(cur) -> None:
    for sql in raw_statements():
        cur.execute(sql)


def resume_offsets(cur, topic: str) -> dict[int, int]:
    cur.execute(f"SELECT KAFKA_PARTITION, MAX(KAFKA_OFFSET) FROM RAW.{TABLES[topic]} GROUP BY 1")
    return {int(p): int(o) for p, o in cur.fetchall()}


def main() -> int:
    from confluent_kafka import Consumer

    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="export files only; no Snowflake")
    ap.add_argument("--topics", nargs="*", default=list(TABLES))
    args = ap.parse_args()

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "snowflake-loader-unused",
                         "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})   # an expired start offset -> oldest kept, never the end
    con = None if args.dry_run else connect()
    cur = con.cursor() if con else None
    try:
        if cur:
            ensure_raw(cur)
        for topic in args.topics:
            resume = resume_offsets(cur, topic) if cur else {}
            files = export_topic(consumer, topic, resume, OUTBOX)
            print(f"{topic}: {len(files)} new file(s)")
            if not cur or not files:
                continue
            for f in files:
                cur.execute(f"PUT 'file://{f.resolve().as_posix()}' @RAW.KAFKA_STAGE/{topic}/ "
                            "AUTO_COMPRESS = FALSE OVERWRITE = FALSE")
            cur.execute(copy_sql(topic))
            loaded = sum(int(r[3]) for r in cur.fetchall() if len(r) > 3 and str(r[1]).upper() == "LOADED")
            cur.execute(f"SELECT COUNT(*) FROM RAW.{TABLES[topic]}")
            print(f"  loaded {loaded:,} rows now; RAW.{TABLES[topic]} holds {cur.fetchone()[0]:,}")
    finally:
        consumer.close()
        if con:
            con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
