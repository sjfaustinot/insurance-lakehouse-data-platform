"""Unit tests for premium calculations."""
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src.transformations.premium import accrued_premium

SCHEMA = "prima decimal(18,2), inicio date, fin date, desde date, hasta date"
COLUMNS = ("prima", "inicio", "fin", "desde", "hasta")


def accrue(spark: SparkSession, start: date, end: date, since: date, until: date):
    df = spark.createDataFrame([(Decimal("13991560.54"), start, end, since, until)], SCHEMA)
    return df.select(accrued_premium(*[F.col(c) for c in COLUMNS]).alias("x"))


@pytest.mark.parametrize(
    "since, until, expected",
    [
        (date(2026, 2, 1), date(2026, 3, 1), "1073325.19"),
        (date(2026, 1, 1), date(2026, 2, 1), "191665.21"),
        (date(2025, 12, 1), date(2026, 1, 1), "0.00"),
    ],
)
def test_accrued_premium_by_month(spark, since, until, expected) -> None:
    value = accrue(spark, date(2026, 1, 27), date(2027, 1, 27), since, until).first()["x"]
    assert float(value) == float(expected)


def test_zero_day_policy_does_not_fail(spark) -> None:
    day = date(2026, 1, 27)
    assert float(accrue(spark, day, day, date(2026, 1, 1), date(2026, 2, 1)).first()["x"]) == 0


def test_money_stays_decimal(spark) -> None:
    result = accrue(spark, date(2026, 1, 27), date(2027, 1, 27), date(2026, 2, 1), date(2026, 3, 1))
    assert isinstance(result.schema["x"].dataType, DecimalType)
