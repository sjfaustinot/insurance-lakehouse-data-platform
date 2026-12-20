"""Contract and Bronze ingestion tests, including reruns and schema changes."""
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.common.config import PipelineConfig
from src.ingestion.bronze import ingest_dataset
from src.quality.contracts import CONTRACTS, ContractError

HEADER = ";".join(CONTRACTS["movimientos"].columns)
PAYLOAD = '{"estado_origen":"NA"}'
ROW_1 = 'EVT1;POLIZA;POL1;CREACION;05/12/2025;2025-12-06;"{""estado_origen"":""NA""}";1;BUS'
ROW_2 = 'EVT2;POLIZA;POL1;RENOVACION;;2025-12-07;"{""estado_origen"":""NA""}";2;BUS'


@pytest.fixture
def landing(tmp_path: Path, spark: SparkSession) -> Path:
    spark.sql("DROP TABLE IF EXISTS spark_catalog.default.bronze_movimientos")
    return tmp_path


def make_config(landing: Path, cutoff: str = "2026-08-31", run_id: str = "run-1") -> PipelineConfig:
    return PipelineConfig.from_params(
        fecha_corte=cutoff, catalogo="spark_catalog", ruta_landing=str(landing), run_id=run_id
    )


def write_file(config: PipelineConfig, *lines: str) -> None:
    """Write a file like the real ones: BOM, semicolons and CRLF."""
    path = Path(config.source_path("movimientos"))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(("\r\n".join(lines) + "\r\n").encode("utf-8-sig"))


def test_bronze_keeps_source_values_and_adds_metadata(spark: SparkSession, landing: Path) -> None:
    config = make_config(landing)
    write_file(config, HEADER, ROW_1, ROW_2)
    result = ingest_dataset(spark, "movimientos", config)
    rows = {r["evento_id"]: r for r in spark.table(result.table).collect()}
    assert result.rows == 2
    assert rows["EVT1"]["fecha_evento"] == "05/12/2025"  # still the original text
    assert rows["EVT1"]["payload"] == PAYLOAD
    assert rows["EVT2"]["fecha_evento"] is None
    assert rows["EVT1"]["_archivo_origen"].endswith("movimientos.csv")
    assert rows["EVT1"]["_run_id"] == "run-1"
    assert rows["EVT1"]["_hash_fila"] != rows["EVT2"]["_hash_fila"]


def test_rerun_does_not_duplicate(spark: SparkSession, landing: Path) -> None:
    write_file(make_config(landing), HEADER, ROW_1, ROW_2)
    ingest_dataset(spark, "movimientos", make_config(landing))
    result = ingest_dataset(spark, "movimientos", make_config(landing, run_id="run-2"))
    table = spark.table(result.table)
    assert table.count() == 2
    assert [r[0] for r in table.select("_run_id").distinct().collect()] == ["run-2"]


def test_new_column_in_next_period_is_accepted(spark: SparkSession, landing: Path) -> None:
    august, september = make_config(landing), make_config(landing, "2026-09-30", "run-2")
    write_file(august, HEADER, ROW_1)
    write_file(september, HEADER + ";canal", ROW_2 + ";Digital")
    ingest_dataset(spark, "movimientos", august)
    result = ingest_dataset(spark, "movimientos", september)
    assert result.drift.new_columns == ("canal",)
    rows = {r["evento_id"]: r["canal"] for r in spark.table(result.table).collect()}
    assert rows == {"EVT1": None, "EVT2": "Digital"}


def test_missing_critical_column_blocks_the_load(spark: SparkSession, landing: Path) -> None:
    config = make_config(landing)
    write_file(config, HEADER.replace("id_entidad;", ""), ROW_1.replace("POL1;", ""))
    with pytest.raises(ContractError, match="id_entidad"):
        ingest_dataset(spark, "movimientos", config)


def test_missing_file_has_a_useful_error(spark: SparkSession, landing: Path) -> None:
    with pytest.raises(ContractError, match="cannot read"):
        ingest_dataset(spark, "movimientos", make_config(landing))
