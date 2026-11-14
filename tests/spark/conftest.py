"""Spark tests run inside the Spark container (`make spark-test`).

The Windows venv has no PySpark: each test module calls pytest.importorskip("pyspark"), so
plain `make test` reports them as skipped instead of hiding them.
"""

import pytest


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.appName("tests").config("spark.sql.shuffle.partitions", "2").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
