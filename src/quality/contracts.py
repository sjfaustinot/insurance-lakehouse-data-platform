"""Data contracts: what each source file is expected to contain."""
from dataclasses import dataclass
from typing import Dict, Sequence, Tuple


class ContractError(Exception):
    """A source breaks its contract and cannot be processed."""


@dataclass(frozen=True)
class SourceContract:
    """Expected columns of a source and the ones the pipeline cannot work without."""

    dataset: str
    key: str
    columns: Tuple[str, ...]
    critical: Tuple[str, ...]


@dataclass(frozen=True)
class SchemaDrift:
    """Differences between a received header and its contract."""

    new_columns: Tuple[str, ...]
    missing_optional: Tuple[str, ...]


CONTRACTS: Dict[str, SourceContract] = {
    c.dataset: c
    for c in (
        SourceContract(
            dataset="clientes",
            key="cliente_id",
            columns=(
                "cliente_id", "tipo_documento", "numero_documento", "fecha_nacimiento", "ciudad",
                "segmento", "correo", "telefono", "fecha_actualizacion", "origen",
            ),
            critical=("cliente_id", "fecha_actualizacion"),
        ),
        SourceContract(
            dataset="polizas",
            key="poliza_id",
            columns=(
                "poliza_id", "cliente_id", "producto", "sucursal", "fecha_inicio_vigencia",
                "fecha_fin_vigencia", "estado", "prima", "moneda", "canal", "fecha_actualizacion",
                "origen",
            ),
            critical=(
                "poliza_id", "cliente_id", "producto", "sucursal", "fecha_inicio_vigencia",
                "fecha_fin_vigencia", "estado", "prima", "fecha_actualizacion",
            ),
        ),
        SourceContract(
            dataset="recaudos",
            key="recaudo_id",
            columns=(
                "recaudo_id", "poliza_id", "fecha_pago", "valor", "medio_pago",
                "estado_transaccion", "referencia_bancaria", "fecha_ingesta", "origen",
            ),
            critical=(
                "recaudo_id", "poliza_id", "fecha_pago", "valor", "estado_transaccion",
                "fecha_ingesta",
            ),
        ),
        SourceContract(
            dataset="siniestros",
            key="siniestro_id",
            columns=(
                "siniestro_id", "poliza_id", "fecha_ocurrencia", "fecha_aviso", "tipo_siniestro",
                "estado", "valor_pagado", "valor_reserva", "ciudad_ocurrencia",
                "fecha_actualizacion", "origen",
            ),
            critical=(
                "siniestro_id", "poliza_id", "fecha_ocurrencia", "valor_pagado", "valor_reserva",
                "fecha_actualizacion",
            ),
        ),
        SourceContract(
            dataset="movimientos",
            key="evento_id",
            columns=(
                "evento_id", "entidad", "id_entidad", "tipo_evento", "fecha_evento",
                "fecha_ingesta", "payload", "secuencia", "origen",
            ),
            critical=(
                "evento_id", "entidad", "id_entidad", "tipo_evento", "fecha_evento",
                "fecha_ingesta", "secuencia",
            ),
        ),
    )
}


def check_header(contract: SourceContract, received: Sequence[str]) -> SchemaDrift:
    """Compare a header with its contract.

    Missing critical columns block the run. New or missing optional columns are
    reported so the caller can raise a warning.
    """
    missing = [c for c in contract.columns if c not in received]
    missing_critical = [c for c in missing if c in contract.critical]
    if missing_critical:
        raise ContractError(f"{contract.dataset}: missing critical columns {missing_critical}")
    return SchemaDrift(
        new_columns=tuple(c for c in received if c not in contract.columns),
        missing_optional=tuple(missing),
    )
