"""Spark tests run in the Spark container (make spark-test). On the host (no pyspark) they are not collected."""

import pytest

try:
    from pyspark.sql import SparkSession
except ImportError:          # host: `make test` skips this folder
    collect_ignore_glob = ["*.py"]
else:
    @pytest.fixture(scope="session")
    def spark():
        s = (SparkSession.builder.master("local[2]").appName("tests")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 2)
             .config("spark.ui.enabled", False)
             .getOrCreate())
        s.sparkContext.setLogLevel("ERROR")
        yield s
        s.stop()
