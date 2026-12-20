"""Premium calculations."""
from pyspark.sql import Column
from pyspark.sql import functions as F


def accrued_premium(
    prima: Column, inicio: Column, fin: Column, desde: Column, hasta: Column
) -> Column:
    """Premium earned in [desde, hasta). Policy coverage is [inicio, fin)."""
    total_days = F.datediff(fin, inicio)
    covered_start = F.greatest(inicio, desde)
    covered_end = F.least(fin, hasta)
    covered_days = F.greatest(F.datediff(covered_end, covered_start), F.lit(0))

    return F.when(
        total_days > 0,
        F.round(prima * covered_days / total_days, 2),
    ).otherwise(F.lit(0))
