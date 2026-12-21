"""Gold data products and consumption views."""
from datetime import date
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.delta_io import replace_table
from src.common.logging_utils import get_logger
from src.transformations.claims import monthly_claims
from src.transformations.premium import accrued_premium

EXPIRING_DAYS = 30
SEGMENT = ["mes", "producto", "sucursal"]


def monthly_exposure(polizas: DataFrame, cutoff: date) -> DataFrame:
    """Exposed policies and accrued premium by month, producto and sucursal.

    A policy is exposed in every month with at least one covered day up to the cutoff.
    """
    cutoff_col = F.lit(cutoff)
    last_day = F.least(F.date_sub("fecha_fin_vigencia", 1), cutoff_col)
    months = (
        polizas.where(F.col("fecha_inicio_vigencia") <= cutoff_col)
        .withColumn(
            "mes",
            F.explode(
                F.sequence(
                    F.trunc("fecha_inicio_vigencia", "month"),
                    F.trunc(last_day, "month"),
                    F.expr("INTERVAL 1 MONTH"),
                )
            ),
        )
        .withColumn(
            "_devengada",
            accrued_premium(
                F.col("prima"),
                F.col("fecha_inicio_vigencia"),
                F.col("fecha_fin_vigencia"),
                F.col("mes"),
                F.least(F.add_months("mes", 1), F.date_add(cutoff_col, 1)),
            ),
        )
    )
    return months.groupBy(*SEGMENT).agg(
        F.count("*").alias("polizas_expuestas"), F.sum("_devengada").alias("prima_devengada")
    )


def build_loss_ratio(polizas: DataFrame, siniestros: DataFrame, cutoff: date) -> DataFrame:
    """One row per month, producto and sucursal.

    The full join keeps claims in months without exposure; their ratio is NULL.
    """
    claims = monthly_claims(siniestros.where(F.col("fecha_ocurrencia") <= F.lit(cutoff)), polizas)
    measures = (
        "polizas_expuestas", "prima_devengada", "siniestros",
        "costo_incurrido", "costo_incurrido_en_vigencia",
    )

    def ratio(cost: str):
        return F.when(
            F.col("prima_devengada") > 0, F.round(F.col(cost) / F.col("prima_devengada"), 4)
        )

    return (
        monthly_exposure(polizas, cutoff)
        .join(claims, SEGMENT, "full")
        .select(*SEGMENT, *[F.coalesce(F.col(m), F.lit(0)).alias(m) for m in measures])
        .withColumn("razon_siniestralidad", ratio("costo_incurrido"))
        .withColumn("razon_siniestralidad_en_vigencia", ratio("costo_incurrido_en_vigencia"))
    )


def _last_activity(
    recaudos: DataFrame, siniestros: DataFrame, movimientos: DataFrame, cutoff: date
) -> DataFrame:
    """Latest payment, claim update or policy event known at the cutoff."""
    sources = [
        recaudos.select("poliza_id", F.col("fecha_pago").alias("_fecha")),
        siniestros.select("poliza_id", F.col("fecha_actualizacion").alias("_fecha")),
        movimientos.where("entidad = 'POLIZA'").select(
            F.col("id_entidad").alias("poliza_id"), F.col("fecha_evento").alias("_fecha")
        ),
    ]
    return (
        reduce(DataFrame.unionByName, sources)
        .where(F.col("_fecha") <= F.lit(cutoff))
        .groupBy("poliza_id")
        .agg(F.max("_fecha").alias("_ultima"))
    )


def build_policy_360(
    polizas: DataFrame,
    clientes: DataFrame,
    recaudos: DataFrame,
    siniestros: DataFrame,
    movimientos: DataFrame,
    cutoff: date,
) -> DataFrame:
    """One row per valid policy. Children are aggregated before joining to avoid fan-out."""
    cutoff_col = F.lit(cutoff)
    payments = (
        recaudos.where((F.col("estado_transaccion") == "Aplicado"))
        .where(F.col("fecha_pago") <= cutoff_col)
        .groupBy("poliza_id")
        .agg(F.sum("valor").alias("_recaudada"), F.count("*").alias("_pagos"))
    )
    claims = (
        siniestros.where(F.col("fecha_ocurrencia") <= cutoff_col)
        .groupBy("poliza_id")
        .agg(
            F.count("*").alias("_siniestros"),
            F.sum(F.col("valor_pagado") + F.col("valor_reserva")).alias("_costo"),
            F.count_if(F.array_contains("_advertencias", "FUERA_DE_VIGENCIA")).alias("_fuera"),
        )
    )
    customers = clientes.select(
        "cliente_id", "segmento", "ciudad", F.lit(True).alias("_cliente_valido")
    )
    end = F.col("fecha_fin_vigencia")
    status = (
        F.when(F.col("estado") == "Cancelada", "Cancelada")
        .when(end <= cutoff_col, "Vencida")
        .when(F.col("fecha_inicio_vigencia") > cutoff_col, "Futura")
        .when(end <= F.date_add(cutoff_col, EXPIRING_DAYS), "Proxima a vencer")
        .otherwise("Vigente")
    )
    paid = F.coalesce("_recaudada", F.lit(0))
    policy_update = F.when(F.col("fecha_actualizacion") <= cutoff_col, F.col("fecha_actualizacion"))
    return (
        polizas.join(customers, "cliente_id", "left")
        .join(payments, "poliza_id", "left")
        .join(claims, "poliza_id", "left")
        .join(_last_activity(recaudos, siniestros, movimientos, cutoff), "poliza_id", "left")
        .select(
            "poliza_id",
            "cliente_id",
            F.coalesce("_cliente_valido", F.lit(False)).alias("cliente_identificado"),
            F.col("segmento").alias("segmento_cliente"),
            F.col("ciudad").alias("ciudad_cliente"),
            "producto",
            "sucursal",
            "canal",
            "fecha_inicio_vigencia",
            "fecha_fin_vigencia",
            F.col("estado").alias("estado_fuente"),
            status.alias("estado_calculado"),
            F.col("prima").alias("prima_emitida"),
            paid.alias("prima_recaudada"),
            F.greatest(F.col("prima") - paid, F.lit(0)).alias("prima_pendiente"),
            F.greatest(paid - F.col("prima"), F.lit(0)).alias("recaudo_excedente"),
            F.coalesce("_pagos", F.lit(0)).alias("pagos_aplicados"),
            F.coalesce("_siniestros", F.lit(0)).alias("siniestros"),
            F.coalesce("_fuera", F.lit(0)).alias("siniestros_fuera_vigencia"),
            F.coalesce("_costo", F.lit(0)).alias("costo_incurrido"),
            F.greatest("_ultima", policy_update).alias("ultima_actividad"),
            F.col("_advertencias").alias("advertencias"),
        )
    )


def create_views(spark: SparkSession, config: PipelineConfig) -> None:
    """Create the views that answer the remaining business questions."""
    # Premiums are grouped by the month the policy starts; collections are those received to date
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {config.table("vw_prima_mensual")} AS
        SELECT CAST(date_trunc('MONTH', fecha_inicio_vigencia) AS DATE) AS mes_inicio_vigencia,
               producto,
               sucursal,
               COUNT(*) AS polizas,
               SUM(prima_emitida) AS prima_emitida,
               SUM(prima_recaudada) AS prima_recaudada,
               SUM(prima_pendiente) AS prima_pendiente,
               SUM(recaudo_excedente) AS recaudo_excedente
        FROM {config.table("gold_poliza_360")}
        GROUP BY 1, 2, 3
        """
    )
    children = (
        ("recaudos", "recaudo_id", "poliza_id", "fecha_pago", "valor"),
        ("siniestros", "siniestro_id", "poliza_id", "fecha_ocurrencia",
         "valor_pagado + valor_reserva"),
        # only policy events carry these warnings, so id_entidad is the policy
        ("movimientos", "evento_id", "id_entidad", "fecha_evento", "CAST(NULL AS DECIMAL(18,2))"),
    )
    warnings = "\nUNION ALL\n".join(
        f"""
        SELECT tipo, '{dataset}' AS dataset, {key} AS id_registro, {policy} AS poliza_id,
               {day} AS fecha, {amount} AS valor
        FROM (SELECT *, explode(_advertencias) AS tipo FROM {config.table("silver_" + dataset)})
        WHERE tipo IN ('FUERA_DE_VIGENCIA', 'POLIZA_EN_CUARENTENA')
        """
        for dataset, key, policy, day, amount in children
    )
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {config.table("vw_discrepancias")} AS
        {warnings}
        UNION ALL
        SELECT 'SIN_POLIZA', dataset, clave,
               get_json_object(registro_original, '$.poliza_id'), NULL, NULL
        FROM {config.table("silver_cuarentena")}
        WHERE array_contains(reglas_incumplidas, 'SIN_POLIZA')
        UNION ALL
        SELECT 'RECAUDO_SUPERA_PRIMA', 'polizas', poliza_id, poliza_id, NULL, recaudo_excedente
        FROM {config.table("gold_poliza_360")}
        WHERE recaudo_excedente > 0
        """
    )


def run_gold(spark: SparkSession, config: PipelineConfig) -> None:
    """Rebuild both products: late data can change any past month."""
    logger = get_logger("gold", config.run_id)

    def silver(name: str) -> DataFrame:
        return spark.table(config.table(f"silver_{name}"))

    products = {
        "gold_poliza_360": build_policy_360(
            silver("polizas"), silver("clientes"), silver("recaudos"), silver("siniestros"),
            silver("movimientos"), config.fecha_corte,
        ),
        "gold_siniestralidad_mensual": build_loss_ratio(
            silver("polizas"), silver("siniestros"), config.fecha_corte
        ),
    }
    for name, df in products.items():
        lineage = df.withColumn("fecha_corte", F.lit(config.fecha_corte)).withColumn(
            "run_id", F.lit(config.run_id)
        )
        replace_table(lineage, config.table(name))
        logger.info("%s published: %s rows", name, spark.table(config.table(name)).count())
    create_views(spark, config)
    logger.info("Consumption views created")
