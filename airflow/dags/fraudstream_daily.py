"""Stage 4: the daily fraudstream pipeline (#103-#106).

  ingest ─► profiles ─► score ─► backfill ─► load_snowflake ─► model_scores ─► dbt_build

Each task runs exactly the command you'd run by hand (`make spark JOB=...`, `make load`, `make dbt-build`), inside the
orchestrator container (docker/orchestrator.Dockerfile, repo mounted at /app). The streaming jobs run in
"availableNow" mode: process what's new since their checkpoint, then stop, so a daily batch run is incremental.
Daily is also the floor: Kafka keeps scored txns and alerts only 7 days, so a missed week loses data (#101).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SPARK = ("/opt/spark/bin/spark-submit --master local[3] "
         "--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5 "
         "--conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 --conf spark.sql.shuffle.partitions=3")   # = compose `spark`
FAILURE_LOG = "/app/data/pipeline_failures.log"


def on_failure(context) -> None:
    """Make a failure visible outside the UI: one line per failed task (Stage 6 can send this to e-mail/Slack)."""
    ti = context["task_instance"]
    line = f"{datetime.now(timezone.utc).isoformat()} FAILED {ti.dag_id}.{ti.task_id} run={context['run_id']}\n"
    os.makedirs(os.path.dirname(FAILURE_LOG), exist_ok=True)
    with open(FAILURE_LOG, "a") as f:
        f.write(line)
    print(line)


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure,
}

with DAG(
    dag_id="fraudstream_daily",
    description="Kafka -> Spark rules -> backfill -> Snowflake -> dbt",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,            # one run for "now", not one per day since start_date
    max_active_runs=1,        # streaming checkpoints must never be used by two runs at once
    default_args=default_args,
    tags=["fraudstream"],
) as dag:
    def step(task_id: str, cmd: str, **kw) -> BashOperator:
        return BashOperator(task_id=task_id, bash_command=cmd, cwd="/app", **kw)

    ingest = step("ingest", f"{SPARK} streaming/ingest.py")
    profiles = step("profiles", f"{SPARK} streaming/profiles.py")
    score = step("score", f"{SPARK} streaming/score_stream.py")
    backfill = step("backfill", "python3 -m batch.backfill")
    load = step("load_snowflake", "python3 -m loader.kafka_to_snowflake")
    model_scores = step("model_scores", "python3 -m ml.score_batch")   # shadow scores; skips if no model (#113)
    dbt_build = step("dbt_build", "dbt build --no-partial-parse --project-dir dbt --profiles-dir dbt")

    ingest >> profiles >> score >> backfill >> load >> model_scores >> dbt_build
