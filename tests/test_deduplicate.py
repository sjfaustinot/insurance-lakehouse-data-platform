"""Unit tests for deterministic deduplication."""
from pyspark.sql import SparkSession

from src.transformations.deduplicate import keep_latest

SCHEMA = "id string, fecha string, hash string"


def test_keeps_latest_row_per_key_and_same_columns(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("A", "2026-01-01", "x"), ("A", "2026-02-01", "y"), ("B", "2026-01-01", "z")], SCHEMA
    )
    result = keep_latest(df, ["id"], ["fecha"])
    assert result.columns == df.columns
    assert {tuple(r) for r in result.collect()} == {
        ("A", "2026-02-01", "y"),
        ("B", "2026-01-01", "z"),
    }


def test_null_date_loses_against_a_real_date(spark: SparkSession) -> None:
    df = spark.createDataFrame([("A", None, "x"), ("A", "2026-01-01", "y")], SCHEMA)
    assert keep_latest(df, ["id"], ["fecha"]).first()["hash"] == "y"


def test_same_timestamp_is_resolved_by_the_tiebreaker(spark: SparkSession) -> None:
    rows = [("A", "2026-01-01", "x"), ("A", "2026-01-01", "y")]
    for ordering in (rows, rows[::-1]):  # input order must not matter
        df = spark.createDataFrame(ordering, SCHEMA)
        assert keep_latest(df, ["id"], ["fecha", "hash"]).first()["hash"] == "y"
