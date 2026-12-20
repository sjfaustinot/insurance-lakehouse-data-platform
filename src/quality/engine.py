"""Rule evaluation, quarantine, quality report and quality gate."""
from typing import Dict, List, Sequence, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.delta_io import replace_slice
from src.quality.contracts import SchemaDrift
from src.quality.rules import ADVERTENCIA, BLOQUEO, INFORMATIVA, Rule

PIPELINE = "insurance_lakehouse"
TOTAL_RULE = "TOTAL_CUARENTENA"
RESULT_SCHEMA = (
    "run_id string, fecha_corte date, tipo string, dataset string, regla string, "
    "dimension string, severidad string, evaluados long, incumplimientos long, "
    "porcentaje double, umbral_pct double, estado string, "
    "valor_esperado decimal(38,2), valor_obtenido decimal(38,2), detalle string"
)


class QualityGateError(Exception):
    """Too many records were rejected to publish reliable data."""


def _broken(rules: Sequence[Rule], severity: str) -> Column:
    """Array with the ids of the broken rules of one severity."""
    ids = [
        F.when(F.expr(r.condition), F.lit(r.rule_id)) for r in rules if r.severity == severity
    ]
    return F.array_compact(F.array(*ids)) if ids else F.array().cast("array<string>")


def evaluate(df: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """Add one column with blocking rules broken and another with warnings."""
    return df.withColumn("_bloqueos", _broken(rules, BLOQUEO)).withColumn(
        "_advertencias", _broken(rules, ADVERTENCIA)
    )


def count_violations(evaluated: DataFrame, rules: Sequence[Rule]) -> Dict[str, int]:
    """Count broken rules and rejected rows in a single pass."""
    row = evaluated.agg(
        F.count_if(F.size("_bloqueos") > 0).alias(TOTAL_RULE),
        *[F.count_if(F.expr(r.condition)).alias(r.rule_id) for r in rules],
    ).first()
    return row.asDict()


def write_quarantine(
    evaluated: DataFrame, dataset: str, key: str, config: PipelineConfig
) -> None:
    """Keep rejected rows with their causes and the original record."""
    rejected = evaluated.where(F.size("_bloqueos") > 0).select(
        F.lit(dataset).alias("dataset"),
        F.col(key).alias("clave"),
        F.col("_bloqueos").alias("reglas_incumplidas"),
        F.to_json("_origen").alias("registro_original"),
        F.lit(PIPELINE).alias("pipeline"),
        F.current_timestamp().alias("_ts_cuarentena"),
        F.lit(config.run_id).alias("_run_id"),
        "_fecha_corte",
        "_archivo_origen",
        "_hash_fila",
    )
    replace_slice(
        rejected,
        config.table("silver_cuarentena"),
        f"dataset = '{dataset}' AND _fecha_corte = '{config.fecha_corte.isoformat()}'",
    )


def write_results(
    spark: SparkSession,
    dataset: str,
    rules: Sequence[Rule],
    counts: Dict[str, int],
    received: int,
    config: PipelineConfig,
) -> None:
    """Save one row per rule for this run, dataset and cutoff date."""
    informative = [
        Rule("DUPLICADO_EXACTO", "UNICIDAD", INFORMATIVA, ""),
        Rule("VERSION_ANTERIOR", "UNICIDAD", INFORMATIVA, ""),
    ]
    total = Rule(TOTAL_RULE, "GENERAL", BLOQUEO, "")
    rows: List[Tuple] = []
    for rule in (*rules, *informative, total):
        broken = counts[rule.rule_id]
        pct = round(100.0 * broken / received, 4) if received else 0.0
        threshold = config.umbral_cuarentena_pct if rule is total else 0.0
        rows.append(
            (
                config.run_id, config.fecha_corte, "CALIDAD", dataset, rule.rule_id,
                rule.dimension, rule.severity, received, broken, pct, threshold,
                "CUMPLE" if pct <= threshold else "NO_CUMPLE",
                None, None, None,
            )
        )
    results = spark.createDataFrame(rows, RESULT_SCHEMA).withColumn(
        "ts_registro", F.current_timestamp()
    )
    replace_slice(
        results,
        config.table("gold_calidad_pipeline"),
        f"run_id = '{config.run_id}' AND dataset = '{dataset}' AND tipo = 'CALIDAD' "
        f"AND fecha_corte = '{config.fecha_corte.isoformat()}'",
    )


def write_rows(
    spark: SparkSession, rows: List[Tuple], kind: str, datasets: Sequence[str], config: PipelineConfig
) -> None:
    """Replace this run's rows of one kind (quality, schema or reconciliation)."""
    names = ", ".join(f"'{d}'" for d in datasets)
    replace_slice(
        spark.createDataFrame(rows, RESULT_SCHEMA).withColumn("ts_registro", F.current_timestamp()),
        config.table("gold_calidad_pipeline"),
        f"run_id = '{config.run_id}' AND tipo = '{kind}' AND dataset IN ({names}) "
        f"AND fecha_corte = '{config.fecha_corte.isoformat()}'",
    )


def write_schema_drift(
    spark: SparkSession, dataset: str, drift: SchemaDrift, config: PipelineConfig
) -> None:
    """Record schema evolution of a source so it is visible in the quality report."""
    rows = [
        (
            config.run_id, config.fecha_corte, "ESQUEMA", dataset, rule, "VALIDEZ", ADVERTENCIA,
            None, len(columns), None, None, "CUMPLE" if not columns else "NO_CUMPLE",
            None, None, ", ".join(columns) or None,
        )
        for rule, columns in (
            ("COLUMNAS_NUEVAS", drift.new_columns),
            ("COLUMNAS_FALTANTES", drift.missing_optional),
        )
    ]
    write_rows(spark, rows, "ESQUEMA", [dataset], config)


def check_gate(spark: SparkSession, config: PipelineConfig) -> None:
    """Stop the run when any dataset exceeds the quarantine threshold."""
    results = spark.table(config.table("gold_calidad_pipeline")).where(
        (F.col("run_id") == config.run_id) & (F.col("regla") == TOTAL_RULE)
    )
    rows = results.collect()  # one row per dataset and cutoff date
    if not rows:
        raise QualityGateError(f"No quality results found for run {config.run_id}")
    failed = [
        f"{r['dataset']} ({r['fecha_corte']}): {r['porcentaje']}% > {config.umbral_cuarentena_pct}%"
        for r in rows
        if r["porcentaje"] > config.umbral_cuarentena_pct
    ]
    if failed:
        raise QualityGateError("Quarantine threshold exceeded: " + "; ".join(sorted(failed)))
