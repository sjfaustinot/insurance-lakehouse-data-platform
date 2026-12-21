"""Run control table: status, duration, volumes and SLA of every execution."""
from contextlib import contextmanager
from datetime import datetime, time, timedelta, timezone
from typing import Dict, Iterator

from pyspark.sql import SparkSession

from src.common.config import BOGOTA, PipelineConfig

SLA_HOUR = time(8, 0)  # data available two hours after the 6:00 schedule
SLA_DAY = 5

COLUMNS: Dict[str, str] = {
    "run_id": "string",
    "fecha_corte": "date",
    "modo": "string",
    "estado": "string",
    "tarea_actual": "string",
    "ultima_tarea_completada": "string",
    "tarea_fallida": "string",
    "error": "string",
    "ts_inicio": "timestamp",
    "ts_fin": "timestamp",
    "duracion_seg": "double",
    "filas_bronze": "long",
    "filas_silver": "long",
    "filas_cuarentena": "long",
    "duplicados": "long",
    "columnas_nuevas": "long",
    "reglas_con_incumplimientos": "long",
    "filas_gold_poliza_360": "long",
    "filas_gold_siniestralidad": "long",
    "umbral_cuarentena_pct": "double",
    "sla_limite": "timestamp",
    "retraso_sla_min": "double",
    "cumple_sla": "boolean",
}


def sla_deadline(config: PipelineConfig) -> datetime:
    """Day 5 of the month after the cutoff, 8:00 Bogota time."""
    next_month = (config.fecha_corte.replace(day=1) + timedelta(days=32)).replace(day=SLA_DAY)
    return datetime.combine(next_month, SLA_HOUR, tzinfo=BOGOTA)


def ensure_control_table(spark: SparkSession, config: PipelineConfig) -> None:
    columns = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {config.table('ctl_ejecuciones')} ({columns}) USING DELTA")


def upsert_run(spark: SparkSession, config: PipelineConfig, values: Dict[str, object]) -> None:
    """Insert or update the run row; columns not given keep their value."""
    values = {"run_id": config.run_id, **values}
    schema = ", ".join(f"{name} {COLUMNS[name]}" for name in values)
    view = "ctl_update"
    spark.createDataFrame([tuple(values.values())], schema).createOrReplaceTempView(view)
    updates = ", ".join(f"t.{name} = s.{name}" for name in values if name != "run_id")
    names = ", ".join(values)
    spark.sql(
        f"""
        MERGE INTO {config.table('ctl_ejecuciones')} AS t
        USING {view} AS s
        ON t.run_id = s.run_id
        WHEN MATCHED THEN UPDATE SET {updates}
        WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({", ".join("s." + n for n in values)})
        """
    )
    spark.catalog.dropTempView(view)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _elapsed_seconds(spark: SparkSession, config: PipelineConfig, end: datetime) -> float:
    # epoch seconds do not depend on the session time zone
    start = spark.sql(
        f"SELECT unix_timestamp(ts_inicio) FROM {config.table('ctl_ejecuciones')} "
        f"WHERE run_id = '{config.run_id}'"
    ).first()[0]
    return round(end.timestamp() - start, 1) if start is not None else 0.0


@contextmanager
def track_task(spark: SparkSession, config: PipelineConfig, task: str) -> Iterator[None]:
    """Record the task start, and its failure with the error before re-raising it."""
    ensure_control_table(spark, config)
    exists = spark.sql(
        f"SELECT 1 FROM {config.table('ctl_ejecuciones')} WHERE run_id = '{config.run_id}'"
    ).count()
    start = {} if exists else {"ts_inicio": _now()}
    upsert_run(
        spark,
        config,
        {
            **start,
            "fecha_corte": config.fecha_corte,
            "modo": config.modo,
            "estado": "EN_CURSO",
            "tarea_actual": task,
            "tarea_fallida": None,
            "error": None,
            "umbral_cuarentena_pct": config.umbral_cuarentena_pct,
        },
    )
    try:
        yield
    except Exception as exc:
        end = _now()
        upsert_run(
            spark,
            config,
            {
                "estado": "FALLIDA",
                "tarea_fallida": task,
                "error": f"{type(exc).__name__}: {exc}"[:2000],
                "ts_fin": end,
                "duracion_seg": _elapsed_seconds(spark, config, end),
            },
        )
        raise
    upsert_run(spark, config, {"ultima_tarea_completada": task})


def _metric(spark: SparkSession, query: str) -> int:
    return int(spark.sql(query).first()[0] or 0)


def record_success(spark: SparkSession, config: PipelineConfig) -> None:
    """Close the run with its volumes, quality summary and SLA compliance."""
    t, cutoff = config.table, f"DATE'{config.fecha_corte.isoformat()}'"
    datasets = ("clientes", "polizas", "recaudos", "siniestros", "movimientos")

    def rows_in(layer: str) -> int:
        return sum(
            _metric(spark, f"SELECT COUNT(*) FROM {t(f'{layer}_{d}')} WHERE _fecha_corte = {cutoff}")
            for d in datasets
        )

    results = f"{t('gold_calidad_pipeline')} WHERE run_id = '{config.run_id}'"
    end, deadline = _now(), sla_deadline(config)
    delay = (end - deadline).total_seconds() / 60
    upsert_run(
        spark,
        config,
        {
            "estado": "EXITOSA",
            "tarea_actual": None,
            "ts_fin": end,
            "duracion_seg": _elapsed_seconds(spark, config, end),
            "filas_bronze": rows_in("bronze"),
            "filas_silver": rows_in("silver"),
            "filas_cuarentena": _metric(
                spark, f"SELECT COUNT(*) FROM {t('silver_cuarentena')} WHERE _fecha_corte = {cutoff}"
            ),
            "duplicados": _metric(
                spark,
                f"SELECT SUM(incumplimientos) FROM {results} AND fecha_corte = {cutoff} "
                "AND regla IN ('DUPLICADO_EXACTO', 'DUPLICADO_NEGOCIO')",
            ),
            "columnas_nuevas": _metric(
                spark, f"SELECT SUM(incumplimientos) FROM {results} AND regla = 'COLUMNAS_NUEVAS'"
            ),
            "reglas_con_incumplimientos": _metric(
                spark,
                f"SELECT COUNT(*) FROM {results} AND tipo = 'CALIDAD' AND incumplimientos > 0 "
                "AND regla <> 'TOTAL_CUARENTENA'",
            ),
            "filas_gold_poliza_360": _metric(spark, f"SELECT COUNT(*) FROM {t('gold_poliza_360')}"),
            "filas_gold_siniestralidad": _metric(
                spark, f"SELECT COUNT(*) FROM {t('gold_siniestralidad_mensual')}"
            ),
            "sla_limite": deadline,
            "retraso_sla_min": round(delay, 1),
            "cumple_sla": delay <= 0,
        },
    )


def mark_failed_if_running(spark: SparkSession, config: PipelineConfig, reason: str) -> None:
    """Used by the job failure task, e.g. after a timeout that skipped the except block."""
    ensure_control_table(spark, config)
    running = spark.sql(
        f"SELECT tarea_actual FROM {config.table('ctl_ejecuciones')} "
        f"WHERE run_id = '{config.run_id}' AND estado = 'EN_CURSO'"
    ).first()
    if running:
        end = _now()
        upsert_run(
            spark,
            config,
            {
                "estado": "FALLIDA",
                "tarea_fallida": running["tarea_actual"],
                "error": reason,
                "ts_fin": end,
                "duracion_seg": _elapsed_seconds(spark, config, end),
            },
        )


def create_control_views(spark: SparkSession, config: PipelineConfig) -> None:
    """Last successful run, with what it processed."""
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {config.table('vw_ultima_ejecucion_exitosa')} AS
        SELECT run_id, fecha_corte, modo, ts_inicio, ts_fin, duracion_seg, filas_bronze,
               filas_silver, filas_cuarentena, duplicados, reglas_con_incumplimientos,
               filas_gold_poliza_360, filas_gold_siniestralidad, cumple_sla, retraso_sla_min
        FROM {config.table('ctl_ejecuciones')}
        WHERE estado = 'EXITOSA'
        ORDER BY ts_fin DESC
        LIMIT 1
        """
    )
