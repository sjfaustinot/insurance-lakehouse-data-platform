"""Unit tests for column standardization."""
from datetime import date
from typing import Optional

import pytest
from pyspark.sql import SparkSession

from src.transformations.standardize import parse_date


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("2025-09-20", date(2025, 9, 20)),
        ("2025/09/20", date(2025, 9, 20)),
        ("20/09/2025", date(2025, 9, 20)),
        ("05/12/2025", date(2025, 12, 5)),  # ambiguous: read as day/month
        (" 2025-09-20 ", date(2025, 9, 20)),
        ("", None),
        (None, None),
        ("abc", None),
        ("2025-02-30", None),  # impossible calendar date
    ],
)
def test_parse_date(spark: SparkSession, raw: Optional[str], expected: Optional[date]) -> None:
    df = spark.createDataFrame([(raw,)], "raw string")
    assert df.select(parse_date("raw")).first()[0] == expected
