"""streaming/dedupe.py on a real stream (#47, #64, #65).

A file stream stands in for Kafka: each step drops a new file, then processAllAvailable() runs
it as its own micro-batch, so the watermark moves between steps like it does on Kafka.
Watermark after a batch = max event_time seen so far - 3 h, applied from the next batch on.
"""

import json
from itertools import count

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streaming.dedupe import dedupe, split_corrupt  # noqa: E402
from streaming.spark_schemas import parse  # noqa: E402

_ids = count()


def txn(txn_id, hhmm, card="card_1"):
    """hhmm = "HH:MM" or "HH:MM:SS" on 2026-09-01 (UTC)."""
    return json.dumps({"txn_id": txn_id, "card_id": card, "customer_id": "c1", "merchant_id": "m1",
                       "mcc": "5411", "amount": 10.0, "currency": "USD", "channel": "online",
                       "lat": None, "lon": None, "status": "approved",
                       "event_time": f"2026-09-01T{hhmm if hhmm.count(':') == 2 else hhmm + ':00'}Z"})


class Stream:
    """A kafka-shaped stream from text files + sinks for good and corrupt rows.

    Sinks are in-memory tables, or Parquet folders when `out` is given: Spark's memory sink
    can't resume from a checkpoint, so restart tests need files.
    """

    def __init__(self, spark, tmp_path, src=None, checkpoints=None, out=None):
        """`src` / `checkpoints` / `out` default to fresh; pass existing ones to restart a stream."""
        self.spark, n, self.out_dir = spark, next(_ids), out
        self.src = src or tmp_path / f"in_{n}"
        self.src.mkdir(exist_ok=True)
        ck = checkpoints or tmp_path / f"ck_{n}"
        lines = spark.readStream.text(str(self.src))
        kafka_like = lines.select(
            F.lit("card_1").cast("binary").alias("key"), F.col("value").cast("binary").alias("value"),
            F.lit(0).alias("partition"), F.lit(0).cast("long").alias("offset"),
            F.current_timestamp().alias("timestamp"))
        good, corrupt = split_corrupt(parse(kafka_like))
        self.good_name, self.bad_name = f"good_{n}", f"bad_{n}"
        self.q_good = self._start(dedupe(good), self.good_name, ck / "good")
        self.q_bad = self._start(corrupt, self.bad_name, ck / "bad")
        self.step = len(list(self.src.glob("*.txt")))

    def _start(self, df, name, ck):
        w = df.writeStream.outputMode("append").option("checkpointLocation", str(ck))
        if self.out_dir:
            return w.format("parquet").option("path", str(self.out_dir / name.split("_")[0])).start()
        return w.format("memory").queryName(name).start()

    def _rows(self, name):
        if self.out_dir:
            path = self.out_dir / name.split("_")[0]
            return self.spark.read.parquet(str(path)).collect() if any(path.glob("*.parquet")) else []
        return self.spark.table(name).collect()

    def send(self, *lines):
        self.step += 1
        (self.src / f"{self.step:03d}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.q_good.processAllAvailable()
        self.q_bad.processAllAvailable()

    def out(self):
        """txn_ids written: by this Stream's queries (memory), or ever, to the `out` folder (Parquet)."""
        return sorted(r["txn_id"] for r in self._rows(self.good_name))

    def corrupt(self):
        return len(self._rows(self.bad_name))

    def dropped_late(self):
        return sum(op.get("numRowsDroppedByWatermark", 0)
                   for p in self.q_good.recentProgress for op in p.get("stateOperators", []))

    def stop(self):
        self.q_good.stop()
        self.q_bad.stop()


@pytest.fixture
def stream(spark, tmp_path):
    s = Stream(spark, tmp_path)
    yield s
    s.stop()


def test_duplicate_in_the_same_batch_is_dropped(stream):
    stream.send(txn("t1", "10:00"), txn("t1", "10:00"), txn("t2", "10:01"))
    assert stream.out() == ["t1", "t2"]


def test_duplicate_in_a_later_batch_within_the_watermark_is_dropped(stream):
    """The restart case (#47): the resent copy arrives later, with the same txn_id + event_time."""
    stream.send(txn("t1", "10:00"), txn("t2", "12:00"))       # watermark -> 09:00
    stream.send(txn("t1", "10:00"), txn("t3", "12:30"))       # t1 is still in state
    assert stream.out() == ["t1", "t2", "t3"]
    assert stream.dropped_late() == 0


def test_txn_older_than_the_watermark_is_dropped_as_late(stream):
    """With a 3 h watermark: max seen 12:00 -> anything before 09:00 is too late, original or copy."""
    stream.send(txn("t1", "12:00"))                            # watermark -> 09:00
    stream.send(txn("late", "08:59"), txn("ok", "09:30"))
    assert stream.out() == ["ok", "t1"]
    assert stream.dropped_late() == 1


def test_copy_of_an_evicted_txn_is_dropped_as_late_not_passed_through(stream):
    """After the watermark passes a txn_id, Spark forgets it. A copy arriving then is also older than
    the watermark, so it's dropped as late: a full replay after a finished run can't double-count."""
    stream.send(txn("t1", "10:00"))
    stream.send(txn("t2", "20:00"))                            # watermark -> 17:00, t1 evicted
    stream.send(txn("t1", "10:00"))
    assert stream.out() == ["t1", "t2"]
    assert stream.dropped_late() == 1


def test_late_but_within_3h_is_kept(stream):
    """The 2% late sends in our data are at most 3 h late (#64): they must survive."""
    stream.send(txn("t1", "12:00"))
    stream.send(txn("late", "09:01"))
    assert stream.out() == ["late", "t1"]


def test_corrupt_rows_are_split_off_before_dedupe_and_all_kept(stream):
    """Corrupt rows may have no txn_id; deduped together they'd collapse into one. They don't."""
    stream.send("garbage", "{}", '{"txn_id": null}', txn("t1", "10:00"))
    assert stream.corrupt() == 3
    assert stream.out() == ["t1"]


def test_dedupe_works_on_a_batch_too(spark):
    rows = [(None, txn(i, "10:00").encode(), "t", 0, n, None) for n, i in enumerate(["a", "a", "b"])]
    df = spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, "
                                     "offset long, timestamp timestamp")
    good, _ = split_corrupt(parse(df))
    assert sorted(r["txn_id"] for r in dedupe(good).collect()) == ["a", "b"]


def test_different_txns_with_the_same_card_and_time_are_both_kept(stream):
    """Dedupe is on txn_id only. A card-testing burst can put several txns in the same second;
    a key bug (event_time, card_id) would silently delete real txns."""
    stream.send(txn("a", "10:00:00"), txn("b", "10:00:00"), txn("c", "10:00:00"))
    assert stream.out() == ["a", "b", "c"]


def test_the_watermark_edge_itself_is_late(stream):
    """Pinned Spark behaviour (measured): a row exactly AT the watermark is dropped too, only rows
    after it are kept. Late sends go up to 10,800 s, so a txn exactly 3 h late can be dropped if
    the previous batch's newest txn matches its send time to the millisecond (0 in our data)."""
    stream.send(txn("t1", "12:00:00"))                         # watermark -> 09:00:00
    stream.send(txn("edge", "09:00:00"), txn("past", "08:59:59"), txn("in", "09:00:01"))
    assert stream.out() == ["in", "t1"]
    assert stream.dropped_late() == 2


def test_watermark_applies_from_the_next_batch(stream):
    """In the first batch nothing is late yet, even a row 4 h before the newest one."""
    stream.send(txn("new", "12:00"), txn("old", "08:00"))
    stream.send(txn("old2", "08:00"))
    assert stream.out() == ["new", "old"]
    assert stream.dropped_late() == 1


def test_corrupt_rows_with_the_same_txn_id_are_all_kept(stream):
    """Corrupt rows are evidence, not txns: they're never deduped."""
    bad = json.dumps({"txn_id": "x", "card_id": "card_1"})    # no event_time, no amount
    stream.send(bad, bad)
    assert stream.corrupt() == 2


def test_restart_from_the_same_checkpoint_keeps_dedupe_state(spark, tmp_path):
    """The point of #47: after a restart, a resent txn must not come out a second time."""
    src, ck, out = tmp_path / "in", tmp_path / "ck", tmp_path / "out"
    first = Stream(spark, tmp_path, src, ck, out)
    first.send(txn("t1", "10:00"))
    assert first.out() == ["t1"]
    first.stop()

    second = Stream(spark, tmp_path, src, ck, out)            # same files + checkpoint + output = a restart
    second.send(txn("t1", "10:00"), txn("t2", "10:05"))       # the producer resent t1
    assert second.out() == ["t1", "t2"]                       # across both runs: t1 once
    second.stop()

    control = Stream(spark, tmp_path)                         # no state: the same copy gets through
    control.send(txn("t1", "10:00"))
    assert control.out() == ["t1"]
    control.stop()


def test_future_clock_txn_cannot_blind_the_stream(stream):
    """#66: a txn from 2099 is corrupt, so the watermark stays put and normal txns keep flowing."""
    future = json.dumps({**json.loads(txn("broken", "10:00")), "event_time": "2099-01-01T00:00:00Z"})
    stream.send(txn("t1", "10:00"), future)
    stream.send(txn("t2", "10:05"))
    assert stream.out() == ["t1", "t2"]
    assert stream.corrupt() == 1 and stream.dropped_late() == 0
