"""Unit tests for claims aggregation and Gold products."""
from datetime import date
from decimal import Decimal as D

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DecimalType

from src.transformations.claims import monthly_claims
from src.transformations.gold import build_loss_ratio, build_policy_360, monthly_exposure

CUTOFF = date(2026, 8, 31)
OUT = ["FUERA_DE_VIGENCIA"]


def policies(spark: SparkSession, *rows: tuple) -> DataFrame:
    """Rows: id, start, end, estado."""
    return spark.createDataFrame(
        [(i, "CLI1", "Autos", "Cali", "Digital", s, e, st, D("365.00"), date(2026, 1, 1), [])
         for i, s, e, st in rows],
        "poliza_id string, cliente_id string, producto string, sucursal string, canal string, "
        "fecha_inicio_vigencia date, fecha_fin_vigencia date, estado string, prima decimal(18,2), "
        "fecha_actualizacion date, _advertencias array<string>",
    )


def claims(spark: SparkSession, *rows: tuple) -> DataFrame:
    """Rows: id, policy, date, paid, reserve, warnings."""
    return spark.createDataFrame(
        [(i, p, d, D(a), D(b), d, w) for i, p, d, a, b, w in rows],
        "siniestro_id string, poliza_id string, fecha_ocurrencia date, valor_pagado decimal(18,2), "
        "valor_reserva decimal(18,2), fecha_actualizacion date, _advertencias array<string>",
    )


@pytest.fixture
def policy(spark: SparkSession) -> DataFrame:
    return policies(spark, ("POL1", date(2025, 7, 15), date(2026, 7, 15), "Vigente"))


def test_monthly_claims_totals_and_excluded_policies(spark, policy) -> None:
    df = monthly_claims(
        claims(
            spark,
            ("S1", "POL1", date(2026, 3, 1), "10.10", "20.20", []),
            ("S2", "POL1", date(2026, 3, 31), "5.00", "0.00", OUT),
            ("S3", "POL1", date(2026, 4, 1), "7.00", "0.00", OUT),
            ("S4", "POL_QUARANTINED", date(2026, 3, 1), "99.00", "0.00", []),
        ),
        policy,
    )
    rows = {r["mes"]: r for r in df.collect()}
    march, april = rows[date(2026, 3, 1)], rows[date(2026, 4, 1)]
    assert (march["siniestros"], march["costo_incurrido"]) == (2, D("35.30"))
    assert march["costo_incurrido_en_vigencia"] == D("30.30")
    assert april["costo_incurrido_en_vigencia"] == 0
    assert isinstance(df.schema["costo_incurrido"].dataType, DecimalType)


def test_exposure_accrues_the_full_premium_of_an_expired_policy(policy) -> None:
    rows = {r["mes"]: r for r in monthly_exposure(policy, CUTOFF).collect()}
    assert len(rows) == 13  # July 2025 to July 2026, both partial
    assert rows[date(2025, 7, 1)]["prima_devengada"] == D("17.00")
    assert sum(r["prima_devengada"] for r in rows.values()) == D("365.00")


def test_exposure_stops_at_the_cutoff(spark) -> None:
    df = policies(
        spark,
        ("POL1", date(2026, 8, 22), date(2027, 8, 22), "Vigente"),
        ("POL2", date(2026, 9, 1), date(2027, 9, 1), "Vigente"),  # starts later
    )
    rows = monthly_exposure(df, CUTOFF).collect()
    assert [(r["mes"], r["polizas_expuestas"], r["prima_devengada"]) for r in rows] == [
        (date(2026, 8, 1), 1, D("10.00"))
    ]


def test_claims_without_exposure_are_kept_with_null_ratio(spark, policy) -> None:
    df = build_loss_ratio(
        policy,
        claims(
            spark,
            ("S1", "POL1", date(2026, 3, 1), "31.00", "31.00", []),
            ("S2", "POL1", date(2023, 1, 1), "5.00", "0.00", OUT),
        ),
        CUTOFF,
    )
    rows = {r["mes"]: r for r in df.collect()}
    assert rows[date(2026, 3, 1)]["razon_siniestralidad"] == 2
    assert rows[date(2023, 1, 1)]["polizas_expuestas"] == 0
    assert rows[date(2023, 1, 1)]["razon_siniestralidad"] is None


def test_policy_360_status_amounts_and_grain(spark) -> None:
    start = date(2025, 9, 1)
    polizas = policies(
        spark,
        ("VIG", start, date(2026, 12, 1), "Vigente"),
        ("PROX", start, date(2026, 9, 30), "Vigente"),
        ("VEN", start, CUTOFF, "Vigente"),  # the end date is not covered
        ("CAN", start, date(2026, 12, 1), "Cancelada"),
    )
    clientes = spark.createDataFrame(
        [("CLI1", "Pyme", "Cali")], "cliente_id string, segmento string, ciudad string"
    )
    recaudos = spark.createDataFrame(
        [
            ("VIG", date(2026, 1, 1), D("100.00"), "Aplicado"),
            ("VIG", date(2026, 2, 1), D("65.00"), "Aplicado"),
            ("VIG", date(2026, 2, 1), D("50.00"), "Reversado"),
            ("PROX", date(2026, 1, 1), D("400.00"), "Aplicado"),
        ],
        "poliza_id string, fecha_pago date, valor decimal(18,2), estado_transaccion string",
    )
    siniestros = claims(
        spark,
        ("S1", "VIG", date(2026, 3, 1), "1.00", "2.00", []),
        ("S2", "VIG", date(2026, 3, 2), "1.00", "2.00", OUT),
    )
    movimientos = spark.createDataFrame(
        [("POLIZA", "VIG", date(2026, 5, 5)), ("POLIZA", "VIG", date(2026, 12, 5))],
        "entidad string, id_entidad string, fecha_evento date",
    )
    df = build_policy_360(polizas, clientes, recaudos, siniestros, movimientos, CUTOFF)
    rows = {r["poliza_id"]: r for r in df.collect()}
    assert df.count() == 4  # several payments and claims do not multiply policies
    assert {k: r["estado_calculado"] for k, r in rows.items()} == {
        "VIG": "Vigente", "PROX": "Proxima a vencer", "VEN": "Vencida", "CAN": "Cancelada",
    }
    assert (rows["VIG"]["prima_recaudada"], rows["VIG"]["prima_pendiente"]) == (D(165), D(200))
    assert (rows["PROX"]["prima_pendiente"], rows["PROX"]["recaudo_excedente"]) == (D(0), D(35))
    assert (rows["VIG"]["siniestros"], rows["VIG"]["costo_incurrido"]) == (2, D(6))
    assert rows["VIG"]["ultima_actividad"] == date(2026, 5, 5)  # ignores events after the cutoff
