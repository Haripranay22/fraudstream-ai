"""Settings shared by the Spark jobs (Stage 2). Numbers live here, not in the jobs."""

import os

# Inside Docker this is the INTERNAL listener (kafka:29092); the compose file sets it (#63)
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# How long Spark waits for late txns, on event_time (#64). Late sends go up to 3 h.
WATERMARK_DELAY = "3 hours"

# A txn can't be swiped after it reached Kafka. event_time more than this far ahead of the
# Kafka timestamp = a broken clock: flagged corrupt, so it can't drag the watermark into the
# future and make every normal txn look "late" (#66). Allows small terminal clock drift.
MAX_FUTURE_SKEW_S = 5 * 60

# Rows per micro-batch, across all partitions (#65). A max-speed backfill puts 14 days in ~34 s;
# without a cap the first batch is the whole topic and the watermark jumps to day 14 at once.
MAX_OFFSETS_PER_TRIGGER = 50_000

# Everything a job keeps lives in the spark-work volume (#60).
# Checkpoints: one folder per job *version* (#65), a new one whenever keys, watermark or
# aggregations change, since old state won't fit the new query. Never two queries on one folder.
WORK_DIR = os.environ.get("SPARK_WORK_DIR", "/opt/spark/work-dir")
CHECKPOINT_ROOT = f"{WORK_DIR}/checkpoints"
OUT_ROOT = f"{WORK_DIR}/out"            # check-job outputs (not pipeline data)

# Category norms for the amount rule's cold start (#70, #73): mean approved amount per mcc over
# the first N days of event time in transactions.raw, built once by score_stream.py. A bank would
# refresh this from last month's history (a daily batch job: Stage 4, Airflow).
NORMS_PROFILE_DAYS = 3
