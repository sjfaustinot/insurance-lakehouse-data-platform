"""Claims aggregations."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def monthly_claims(siniestros: DataFrame, polizas: DataFrame) -> DataFrame:
    """Claims by month of occurrence, producto and sucursal."""
    polizas_dims = polizas.select("poliza_id", "producto", "sucursal")

    joined = siniestros.join(polizas_dims, on="poliza_id", how="inner")

    en_vigencia = ~F.coalesce(
        F.array_contains(F.col("_advertencias"), "FUERA_DE_VIGENCIA"),
        F.lit(False),
    )

    costo = F.coalesce(F.col("valor_pagado"), F.lit(0)) + F.coalesce(
        F.col("valor_reserva"), F.lit(0)
    )

    return (
        joined.withColumn("mes", F.trunc(F.col("fecha_ocurrencia"), "month"))
        .withColumn("_costo", costo)
        .withColumn("_en_vigencia", en_vigencia)
        .groupBy("mes", "producto", "sucursal")
        .agg(
            F.count("*").alias("siniestros"),
            F.round(F.sum("_costo"), 2).alias("costo_incurrido"),
            F.round(
                F.coalesce(
                    F.sum(F.when(F.col("_en_vigencia"), F.col("_costo"))),
                    F.lit(0),
                ),
                2,
            ).alias("costo_incurrido_en_vigencia"),
        )
        .orderBy("mes", "producto", "sucursal")
    )