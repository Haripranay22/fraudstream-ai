"""Where ml/ gets raw txns + labels. The generator source strips everything the stream wouldn't
see: only RAW_FIELDS leave here, in send order (what Kafka holds), plus fraud.labels records.
This is the one place in ml/ that imports the generator."""

from __future__ import annotations

from generator.entities import load_config
from generator.patterns import generate
from streaming.schemas import RAW_FIELDS


def from_generator(seed: int | None = None) -> tuple[list[dict], list[dict]]:
    cfg = load_config()
    if seed is not None:
        cfg["seed"] = seed
    ds = generate(cfg)                       # labels.delay_enabled stays as configured (off, #75)
    raw = [{k: e.txn[k] for k in RAW_FIELDS} for e in ds.events]   # events are in send order
    return raw, ds.labels
