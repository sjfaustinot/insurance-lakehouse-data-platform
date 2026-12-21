"""Reconciliation and run control tests."""
import pytest
from pyspark.sql import SparkSession

from src.common.control import mark_failed_if_running, record_success, track_task
from src.quality.contracts import CONTRACTS
from src.quality.reconciliation import (
    ReconciliationError, assert_checks, bronze_silver_checks, gold_checks,
)
from src.transformations.gold import run_gold
from tests.test_silver import landing, load, make_config  # noqa: F401  (fixture)

CTL = "spark_catalog.default.ctl_ejecuciones"


def all_checks(spark: SparkSession, config) -> list:
    checks = [c for d in CONTRACTS for c in bronze_silver_checks(spark, d, config)]
    return checks + gold_checks(spark, config)


def test_layers_reconcile_and_the_run_is_closed(spark, landing) -> None:  # noqa: F811
    config = make_config(landing)
    with track_task(spark, config, "silver"):
        load(
            spark,
            config,
            polizas=[{}, {"poliza_id": "POL2", "prima": "-5.00"}],
            recaudos=[{}, {"recaudo_id": "REC2", "poliza_id": "POL2"}, {}],
            movimientos=[{"fecha_evento": "2025-12-31"}],
        )
    with track_task(spark, config, "gold"):
        run_gold(spark, config)
    checks = all_checks(spark, config)
    assert [c.name for c in checks if not c.passed] == []
    paid = next(c for c in checks if c.name == "MONTO_RECAUDO_APLICADO")
    assert paid.detail == "Excluido por póliza en cuarentena: 100.00"

    discrepancies = spark.table("spark_catalog.default.vw_discrepancias").collect()
    assert {(r["tipo"], r["dataset"], r["id_registro"], r["poliza_id"]) for r in discrepancies} == {
        ("POLIZA_EN_CUARENTENA", "recaudos", "REC2", "POL2"),
        ("FUERA_DE_VIGENCIA", "movimientos", "EVT1", "POL1"),
    }

    record_success(spark, config)
    run = spark.table(CTL).first()
    assert (run["estado"], run["ultima_tarea_completada"]) == ("EXITOSA", "gold")
    assert (run["filas_bronze"], run["filas_cuarentena"], run["duplicados"]) == (8, 1, 1)
    assert 0 <= run["duracion_seg"] < 600  # not shifted by the time zone


def test_a_lost_silver_row_breaks_reconciliation(spark, landing) -> None:  # noqa: F811
    config = make_config(landing)
    load(spark, config, recaudos=[{}, {"recaudo_id": "REC2", "valor": "200.00"}])
    spark.sql("DELETE FROM spark_catalog.default.silver_recaudos WHERE recaudo_id = 'REC2'")
    with pytest.raises(ReconciliationError, match="recaudos.CONTEO_BRONZE_SILVER: 2 != 1"):
        assert_checks(bronze_silver_checks(spark, "recaudos", config))


def test_a_failed_task_is_recorded_with_its_error(spark, landing) -> None:  # noqa: F811
    config = make_config(landing)
    with pytest.raises(ValueError):
        with track_task(spark, config, "silver"):
            raise ValueError("boom")
    run = spark.table(CTL).where(f"run_id = '{config.run_id}'").first()
    assert (run["estado"], run["tarea_fallida"], run["error"]) == (
        "FALLIDA", "silver", "ValueError: boom",
    )


def test_a_killed_task_is_closed_with_its_name(spark, landing) -> None:  # noqa: F811
    config = make_config(landing)
    with track_task(spark, config, "gold"):
        pass  # a timeout leaves the row in EN_CURSO, without running the except block
    mark_failed_if_running(spark, config, "timeout")
    run = spark.table(CTL).where(f"run_id = '{config.run_id}'").first()
    assert (run["estado"], run["tarea_fallida"], run["error"]) == ("FALLIDA", "gold", "timeout")
