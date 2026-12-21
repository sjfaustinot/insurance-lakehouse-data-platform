"""Unit tests for pipeline parameters."""
from datetime import date

import pytest

from src.common.config import PipelineConfig


def test_empty_date_defaults_to_previous_month_end() -> None:
    config = PipelineConfig.from_params(today=date(2026, 3, 5))
    assert config.fecha_corte == date(2026, 2, 28)


def test_paths_and_tables_come_from_parameters() -> None:
    config = PipelineConfig.from_params(fecha_corte="2026-08-31", catalogo="qa", esquema="seguros")
    assert config.table("bronze_polizas") == "qa.seguros.bronze_polizas"
    assert config.source_path("polizas") == (
        "/Volumes/qa/seguros/volume1/landing/fecha_corte=2026-08-31/polizas.csv"
    )


@pytest.mark.parametrize(
    "params",
    [
        {"fecha_corte": "31/08/2026"},
        {"modo": "otro"},
        {"esquema": "x; DROP TABLE y"},
        {"run_id": "1' OR '1'='1"},
    ],
)
def test_invalid_parameters_are_rejected(params: dict) -> None:
    with pytest.raises(ValueError):
        PipelineConfig.from_params(**params)
