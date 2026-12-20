"""Reconciliation of counts, amounts and keys between layers."""
from dataclasses import dataclass
from decimal import Decimal
from typing import List, Sequence, Union

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.ingestion.bronze import read_source
from src.quality.contracts import CONTRACTS
from src.quality.engine import TOTAL_RULE, write_rows
from src.quality.rules import AMOUNT_COLUMNS, BLOQUEO
from src.transformations.deduplicate import keep_latest
from src.transformations.silver import standardize, version_column

Number = Union[int, Decimal]


class ReconciliationError(Exception):
    """Two layers disagree: the published data cannot be trusted."""


@dataclass(frozen=True)
class Check:
    """Expected value from the previous layer against the value obtained in the next one."""

    name: str
    dataset: str
    expected: Number
    obtained: Number
    tolerance: Decimal = Decimal(0)
    detail: str = ""

    @property
    def passed(self) -> bool:
        return abs(Decimal(self.expected) - Decimal(self.obtained)) <= self.tolerance


def _scalar(spark: SparkSession, query: str) -> Decimal:
    value = spark.sql(query).first()[0]
    return Decimal(value or 0)


def bronze_silver_checks(spark: SparkSession, dataset: str, config: PipelineConfig) -> List[Check]:
    """File = Bronze, and Bronze = Silver + quarantine after removing duplicates."""
    contract = CONTRACTS[dataset]
    cutoff = F.lit(config.fecha_corte)
    amounts = [c for c in AMOUNT_COLUMNS if c in contract.columns]
    bronze = spark.table(config.table(f"bronze_{dataset}")).where(F.col("_fecha_corte") == cutoff)

    # Same deduplication as Silver, rebuilt independently from Bronze
    latest = keep_latest(
        standardize(bronze, contract), ["_clave"], [version_column(contract), "_hash_fila"]
    )
    quarantine = spark.table(config.table("silver_cuarentena")).where(
        (F.col("dataset") == dataset) & (F.col("_fecha_corte") == cutoff)
    )
    silver = spark.table(config.table(f"silver_{dataset}"))
    expected = (
        latest.join(quarantine.select("_hash_fila"), "_hash_fila", "left_anti")
        .join(silver.select(contract.key, F.col("_fecha_corte").alias("_corte_silver")),
              contract.key, "left")
        # a newer version received in another cutoff is kept in Silver instead of this one
        .withColumn("_otra_version", F.coalesce(F.col("_corte_silver") != cutoff, F.lit(False)))
        .agg(
            F.count_if(~F.col("_otra_version")).alias("rows"),
            F.count_if(F.col("_otra_version")).alias("other_version"),
            *[F.sum(F.when(~F.col("_otra_version"), F.col(c))).alias(c) for c in amounts],
        )
        .first()
    )
    obtained = (
        silver.where(F.col("_fecha_corte") == cutoff)
        .agg(F.count("*").alias("rows"), *[F.sum(c).alias(c) for c in amounts])
        .first()
    )
    reported = (
        spark.table(config.table("gold_calidad_pipeline"))
        .where(
            (F.col("run_id") == config.run_id) & (F.col("dataset") == dataset)
            & (F.col("regla") == TOTAL_RULE) & (F.col("fecha_corte") == cutoff)
        )
        .agg(F.sum("incumplimientos"))
        .first()[0]
    )
    checks = [
        Check(
            "CONTEO_ARCHIVO_BRONZE", dataset,
            read_source(spark, config.source_path(dataset)).count(), bronze.count(),
        ),
        Check(
            "CONTEO_BRONZE_SILVER", dataset, expected["rows"], obtained["rows"],
            detail=f"{expected['other_version']} con versión más reciente en otro corte",
        ),
        Check("CONTEO_CUARENTENA", dataset, reported or 0, quarantine.count()),
    ]
    checks += [
        Check(f"MONTO_{c}", dataset, Decimal(expected[c] or 0), Decimal(obtained[c] or 0))
        for c in amounts
    ]
    return checks


def gold_checks(spark: SparkSession, config: PipelineConfig) -> List[Check]:
    """Silver = Gold for policies, premiums, payments and claims."""
    t = config.table
    cutoff = f"DATE'{config.fecha_corte.isoformat()}'"

    def gold_sum(table: str, column: str) -> Decimal:
        return _scalar(spark, f"SELECT SUM({column}) FROM {t(table)}")

    def split(table: str, measure: str, condition: str) -> List[Decimal]:
        """Measure for children of valid policies and for the excluded ones."""
        row = spark.sql(
            f"""
            SELECT SUM(CASE WHEN p.poliza_id IS NOT NULL THEN {measure} END),
                   SUM(CASE WHEN p.poliza_id IS NULL THEN {measure} END)
            FROM {t(table)} c
            LEFT JOIN {t("silver_polizas")} p ON c.poliza_id = p.poliza_id
            WHERE {condition}
            """
        ).first()
        return [Decimal(v or 0) for v in row]

    paid, paid_out = split(
        "silver_recaudos", "c.valor",
        f"c.estado_transaccion = 'Aplicado' AND c.fecha_pago <= {cutoff}",
    )
    cost, cost_out = split(
        "silver_siniestros", "c.valor_pagado + c.valor_reserva", f"c.fecha_ocurrencia <= {cutoff}"
    )
    claims, claims_out = split("silver_siniestros", "1", f"c.fecha_ocurrencia <= {cutoff}")
    accrued = _scalar(
        spark,
        f"""
        SELECT SUM(prima * GREATEST(0, DATEDIFF(LEAST(fecha_fin_vigencia, {cutoff} + 1),
                                               fecha_inicio_vigencia))
                   / DATEDIFF(fecha_fin_vigencia, fecha_inicio_vigencia))
        FROM {t("silver_polizas")}
        WHERE fecha_inicio_vigencia <= {cutoff}
        """,
    )
    policy_months = gold_sum("gold_siniestralidad_mensual", "polizas_expuestas")
    excluded = "Excluido por póliza en cuarentena: {}"
    return [
        Check(
            "CONTEO_SILVER_GOLD_POLIZAS", "gold",
            _scalar(spark, f"SELECT COUNT(*) FROM {t('silver_polizas')}"),
            _scalar(spark, f"SELECT COUNT(*) FROM {t('gold_poliza_360')}"),
        ),
        Check(
            "UNICIDAD_POLIZA_360", "gold",
            _scalar(spark, f"SELECT COUNT(*) FROM {t('gold_poliza_360')}"),
            _scalar(spark, f"SELECT COUNT(DISTINCT poliza_id) FROM {t('gold_poliza_360')}"),
        ),
        Check(
            "MONTO_PRIMA_EMITIDA", "gold",
            _scalar(spark, f"SELECT SUM(prima) FROM {t('silver_polizas')}"),
            gold_sum("gold_poliza_360", "prima_emitida"),
        ),
        Check(
            "MONTO_RECAUDO_APLICADO", "gold", paid, gold_sum("gold_poliza_360", "prima_recaudada"),
            detail=excluded.format(paid_out),
        ),
        Check(
            "MONTO_COSTO_INCURRIDO_360", "gold", cost,
            gold_sum("gold_poliza_360", "costo_incurrido"), detail=excluded.format(cost_out),
        ),
        Check(
            "MONTO_COSTO_INCURRIDO_MENSUAL", "gold", cost,
            gold_sum("gold_siniestralidad_mensual", "costo_incurrido"),
            detail=excluded.format(cost_out),
        ),
        Check(
            "CONTEO_SINIESTROS_MENSUAL", "gold", claims,
            gold_sum("gold_siniestralidad_mensual", "siniestros"),
            detail=excluded.format(claims_out),
        ),
        Check(
            "MONTO_PRIMA_DEVENGADA", "gold", accrued,
            gold_sum("gold_siniestralidad_mensual", "prima_devengada"),
            # each policy-month is rounded to cents
            tolerance=Decimal("0.005") * policy_months + Decimal("0.01"),
            detail="Cálculo independiente sobre Silver; tolerancia por redondeo mensual",
        ),
    ]


def save_checks(spark: SparkSession, checks: Sequence[Check], config: PipelineConfig) -> None:
    """Store the checks in gold_calidad_pipeline as RECONCILIACION rows."""
    rows = []
    for c in checks:
        expected, obtained = Decimal(c.expected), Decimal(c.obtained)
        diff_pct = float(abs(expected - obtained) / expected * 100) if expected else 0.0
        rows.append(
            (
                config.run_id, config.fecha_corte, "RECONCILIACION", c.dataset, c.name,
                "CONSISTENCIA", BLOQUEO, None, 0 if c.passed else 1, round(diff_pct, 6),
                None, "CUMPLE" if c.passed else "NO_CUMPLE", expected, obtained, c.detail or None,
            )
        )
    datasets = sorted({c.dataset for c in checks})
    write_rows(spark, rows, "RECONCILIACION", datasets, config)


def assert_checks(checks: Sequence[Check]) -> None:
    """Fail with every broken check listed."""
    failed = [f"{c.dataset}.{c.name}: {c.expected} != {c.obtained}" for c in checks if not c.passed]
    if failed:
        raise ReconciliationError("Reconciliation failed: " + "; ".join(failed))
