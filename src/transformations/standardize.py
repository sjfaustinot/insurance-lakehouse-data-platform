"""Reusable column standardization functions."""
from pyspark.sql import Column
from pyspark.sql import functions as F

DATE_FORMATS = ("yyyy-MM-dd", "yyyy/MM/dd", "dd/MM/yyyy")


def parse_date(col_name: str) -> Column:
    """Parse a text column in any supported format; return NULL if none match."""
    cleaned = F.trim(F.col(col_name))
    candidates = [
        F.try_to_timestamp(cleaned, F.lit(fmt)).cast("date")
        for fmt in DATE_FORMATS
    ]
    return F.coalesce(*candidates)
