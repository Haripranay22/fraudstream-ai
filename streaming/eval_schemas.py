"""Spark schema for fraud.labels. EVALUATION ONLY (#63).

Labels are ground truth: the scoring stream must never read them, or the model and rules
would see the answer. Only checks, training and evaluation code may import this module;
tests/test_streaming_boundaries.py enforces that.

Parse with `streaming.spark_schemas.parse(df, LABEL_SCHEMA, "label_time", LABEL_REQUIRED,
max_future_s=None)`: label_time isn't a swipe time, so no future-clock check.
"""

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

LABEL_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("fraud_pattern", StringType()),
    StructField("attack_id", StringType()),
    StructField("attack_seq", IntegerType()),
    StructField("label_time", StringType()),    # parse() turns it into a timestamp
])

LABEL_REQUIRED = ("txn_id", "fraud_pattern", "attack_id", "label_time")
