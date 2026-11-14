"""Drop duplicate txns on txn_id, within the watermark (#47, #64, #65).

Why: the producer resends everything after a restart (at-least-once, #47). A duplicate would
look like a second swipe: a fake velocity burst. txn_ids are deterministic, so a resent txn has
the same txn_id and event_time as the original.

Order matters: split off corrupt rows *first*. Their txn_id may be null, and every null would
share one dedupe key, so all corrupt rows after the first would vanish.

What the watermark means here (#64): Spark remembers each txn_id until the watermark
(max event_time seen - 3 h) passes it, then forgets it. Two consequences:
- a duplicate that arrives within 3 h (event time) of the original is dropped: the normal case;
- any row whose event_time is already older than the watermark is dropped as "late", original
  or copy. With a 3 h watermark no txn in our data is that late, so in practice only replayed
  copies are. Spark reports these as numRowsDroppedByWatermark.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.settings import WATERMARK_DELAY


def split_corrupt(parsed: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(good rows, corrupt rows) from parse() output."""
    return parsed.filter(~F.col("_corrupt")), parsed.filter(F.col("_corrupt"))


def dedupe(good: DataFrame, delay: str = WATERMARK_DELAY) -> DataFrame:
    """One row per txn_id. On a stream: stateful, bounded by the watermark. On a batch (training,
    backfills) there's no watermark: Spark sees all rows at once, so a plain dropDuplicates."""
    if not good.isStreaming:
        return good.dropDuplicates(["txn_id"])
    return good.withWatermark("event_time", delay).dropDuplicatesWithinWatermark(["txn_id"])
