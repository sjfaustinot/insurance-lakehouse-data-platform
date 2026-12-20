"""Smoke test: the local environment behaves like the target one."""
from pyspark.sql import SparkSession


def test_spark_runs_in_ansi_mode(spark: SparkSession) -> None:
    assert spark.range(5).count() == 5
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
