"""Read a whole Kafka topic without a consumer group (nothing committed): used by checks and batch jobs."""

from __future__ import annotations

import json


def read_topic(bootstrap: str, topic: str) -> list[tuple[int, str | None, dict | None, int]]:
    """(partition, key, JSON value or None if invalid, record timestamp ms) for every message, from the oldest kept."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "read-topic-unused", "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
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
                except (ValueError, TypeError):
                    value = None
                out.append((p, key, value, msg.timestamp()[1]))
                if msg.offset() + 1 >= high:
                    break
        return out
    finally:
        c.close()
