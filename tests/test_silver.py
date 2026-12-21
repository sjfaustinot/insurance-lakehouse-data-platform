"""Integration tests: Bronze to Silver with rules, quarantine, reruns and full mode."""
from pathlib import Path
from typing import Dict, List

import pytest
from pyspark.sql import SparkSession

from src.common.config import PipelineConfig
from src.ingestion.bronze import ingest_dataset
from src.quality.contracts import CONTRACTS
from src.quality.engine import QualityGateError, check_gate
from src.transformations.silver import run_silver

DEFAULTS: Dict[str, Dict[str, str]] = {
    "clientes": dict(
        cliente_id="CLI1", tipo_documento="CC", numero_documento="100",
        fecha_nacimiento="1990-01-01", fecha_actualizacion="2026-01-01",
    ),
    "polizas": dict(
        poliza_id="POL1", cliente_id="CLI1", producto="Autos", sucursal="Cali",
        fecha_inicio_vigencia="2026-01-01", fecha_fin_vigencia="2027-01-01", estado="Vigente",
        prima="1000.00", moneda="COP", fecha_actualizacion="2026-01-01",
    ),
    "recaudos": dict(
        recaudo_id="REC1", poliza_id="POL1", fecha_pago="2026-02-01", valor="100.00",
        estado_transaccion="Aplicado", fecha_ingesta="2026-02-02",
    ),
    "siniestros": dict(
        siniestro_id="SIN1", poliza_id="POL1", fecha_ocurrencia="2026-03-01",
        fecha_aviso="2026-03-02", estado="Abierto", valor_pagado="10.00", valor_reserva="20.00",
        fecha_actualizacion="2026-03-03",
    ),
    "movimientos": dict(
        evento_id="EVT1", entidad="POLIZA", id_entidad="POL1", tipo_evento="CREACION",
        fecha_evento="2026-01-01", fecha_ingesta="2026-01-02", secuencia="1",
    ),
}


@pytest.fixture
def landing(tmp_path: Path, spark: SparkSession) -> Path:
    for table in spark.catalog.listTables("default"):
        if not table.isTemporary:
            kind = "VIEW" if table.tableType == "VIEW" else "TABLE"
            spark.sql(f"DROP {kind} IF EXISTS spark_catalog.default.{table.name}")
    return tmp_path


def make_config(landing: Path, **params: str) -> PipelineConfig:
    base = dict(fecha_corte="2026-08-31", run_id="run-1", umbral_cuarentena_pct="100")
    return PipelineConfig.from_params(
        catalogo="spark_catalog", ruta_landing=str(landing), **{**base, **params}
    )


def load(spark: SparkSession, config: PipelineConfig, **rows: List[Dict[str, str]]) -> None:
    """Write the five files (one default row unless overridden) and run Bronze and Silver."""
    for dataset, contract in CONTRACTS.items():
        lines = [";".join(contract.columns)]
        for row in rows.get(dataset, [{}]):
            merged = {**DEFAULTS[dataset], **row}
            lines.append(";".join(merged.get(c, "") for c in contract.columns))
        path = Path(config.source_path(dataset))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        ingest_dataset(spark, dataset, config)
    run_silver(spark, config)


def quarantine(spark: SparkSession) -> Dict[str, List[str]]:
    rows = spark.table("spark_catalog.default.silver_cuarentena").collect()
    return {r["clave"]: list(r["reglas_incumplidas"]) for r in rows}


def silver(spark: SparkSession, dataset: str) -> Dict[str, object]:
    rows = spark.table(f"spark_catalog.default.silver_{dataset}").collect()
    return {r[CONTRACTS[dataset].key]: r for r in rows}


def test_invalid_rows_are_quarantined_with_their_cause(spark, landing) -> None:
    load(
        spark,
        make_config(landing),
        polizas=[
            {},
            {"poliza_id": "POL2", "prima": "-5.00"},
            {"poliza_id": "POL3", "fecha_fin_vigencia": "2022-01-01"},
        ],
        recaudos=[
            {},
            {"recaudo_id": "REC2", "fecha_pago": ""},
            {"recaudo_id": "REC3", "fecha_pago": "31-12"},
            {"recaudo_id": "REC4", "poliza_id": "POL_ORF"},
        ],
    )
    assert quarantine(spark) == {
        "POL2": ["NEGATIVO_prima"],
        "POL3": ["VIGENCIA_INVALIDA"],
        "REC2": ["COMPLETITUD_fecha_pago"],
        "REC3": ["FORMATO_fecha_pago"],
        "REC4": ["SIN_POLIZA"],
    }
    assert set(silver(spark, "polizas")) == {"POL1"}
    assert set(silver(spark, "recaudos")) == {"REC1"}


def test_valid_exceptions_continue_with_a_warning(spark, landing) -> None:
    load(
        spark,
        make_config(landing),
        polizas=[
            {},
            {"poliza_id": "POL2", "prima": "-5.00"},
            {"poliza_id": "POL3", "cliente_id": "CLI_ORF"},
        ],
        siniestros=[
            {"fecha_ocurrencia": "2025-01-01"},
            {"siniestro_id": "SIN2", "poliza_id": "POL2"},
            {"siniestro_id": "SIN3", "fecha_ocurrencia": "2027-01-01"},
        ],
    )
    claims = silver(spark, "siniestros")
    assert silver(spark, "polizas")["POL3"]["_advertencias"] == ["SIN_CLIENTE"]
    assert claims["SIN1"]["_advertencias"] == ["FUERA_DE_VIGENCIA"]
    assert claims["SIN2"]["_advertencias"] == ["POLIZA_EN_CUARENTENA"]
    # the end date itself is not covered
    assert "FUERA_DE_VIGENCIA" in claims["SIN3"]["_advertencias"]


def test_policy_events_outside_coverage_get_a_warning(spark, landing) -> None:
    load(
        spark,
        make_config(landing),
        polizas=[{}, {"poliza_id": "POL2", "prima": "-5.00"}],
        movimientos=[
            {},  # on the start date: covered
            {"evento_id": "EVT2", "fecha_evento": "2025-12-31"},
            {"evento_id": "EVT3", "fecha_evento": "2027-01-01", "fecha_ingesta": "2027-01-02"},
            {"evento_id": "EVT4", "entidad": "CLIENTE", "id_entidad": "CLI1",
             "fecha_evento": "2025-12-31"},
            {"evento_id": "EVT5", "id_entidad": "POL2", "fecha_evento": "2025-12-31"},
        ],
    )
    events = {k: r["_advertencias"] for k, r in silver(spark, "movimientos").items()}
    assert events == {  # other entities and quarantined policies have no coverage to compare
        "EVT1": [], "EVT2": ["FUERA_DE_VIGENCIA"], "EVT3": ["FUERA_DE_VIGENCIA"],
        "EVT4": [], "EVT5": [],
    }


def test_exact_and_business_duplicates(spark, landing) -> None:
    load(spark, make_config(landing), recaudos=[{}, {}, {"recaudo_id": "REC9"}])
    assert set(silver(spark, "recaudos")) == {"REC1"}
    assert quarantine(spark) == {"REC9": ["DUPLICADO_NEGOCIO"]}


def test_corrected_rerun_does_not_leave_stale_rows(spark, landing) -> None:
    load(spark, make_config(landing), recaudos=[{}, {"recaudo_id": "REC2", "valor": "7.00"}])
    load(
        spark,
        make_config(landing, run_id="run-2"),
        recaudos=[{}, {"recaudo_id": "REC2", "valor": "-7.00"}],
    )
    assert set(silver(spark, "recaudos")) == {"REC1"}
    assert quarantine(spark) == {"REC2": ["NEGATIVO_valor"]}


def test_next_period_keeps_newest_version_and_full_mode_matches(spark, landing) -> None:
    load(spark, make_config(landing), polizas=[{}, {"poliza_id": "POL2", "canal": "Asesor"}])
    september = dict(fecha_corte="2026-09-30", run_id="run-2")
    changes = [
        {"estado": "Cancelada", "fecha_actualizacion": "2026-09-10"},
        {"poliza_id": "POL2", "estado": "Vencida", "fecha_actualizacion": "2025-01-01"},  # late
    ]
    load(spark, make_config(landing, **september), polizas=changes)
    incremental = {k: r["estado"] for k, r in silver(spark, "polizas").items()}
    assert incremental == {"POL1": "Cancelada", "POL2": "Vigente"}
    run_silver(spark, make_config(landing, modo="full", **september))
    assert {k: r["estado"] for k, r in silver(spark, "polizas").items()} == incremental


def test_gate_stops_the_run_above_the_threshold(spark, landing) -> None:
    rows = [{}, {"recaudo_id": "REC2", "valor": "-1.00"}]
    load(spark, make_config(landing), recaudos=rows)
    check_gate(spark, make_config(landing))
    with pytest.raises(QualityGateError, match="recaudos"):
        check_gate(spark, make_config(landing, umbral_cuarentena_pct="5"))


def test_cutoff_without_bronze_data_fails_before_writing(spark, landing) -> None:
    load(spark, make_config(landing))
    with pytest.raises(ValueError, match="no rows for fecha_corte=2026-11-30"):
        run_silver(spark, make_config(landing, fecha_corte="2026-11-30", run_id="run-2"))
    results = spark.table("spark_catalog.default.gold_calidad_pipeline")
    assert results.where("run_id = 'run-2'").count() == 0
