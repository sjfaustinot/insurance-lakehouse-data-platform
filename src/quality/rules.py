"""Quality rules. Each condition is a SQL expression that is true when the row breaks the rule.

Severities:
- BLOQUEO: the record goes to quarantine.
- ADVERTENCIA: the record continues, flagged in _advertencias.
- INFORMATIVA: only counted.

Columns starting with "_" are helpers added by src.transformations.silver.
"""
from dataclasses import dataclass
from typing import Dict, Tuple

from src.quality.contracts import CONTRACTS

BLOQUEO = "BLOQUEO"
ADVERTENCIA = "ADVERTENCIA"
INFORMATIVA = "INFORMATIVA"

LATE_EVENT_DAYS = 45  # 99% of the received events arrive within this window

AMOUNT_COLUMNS = ("prima", "valor", "valor_pagado", "valor_reserva")
INTEGER_COLUMNS = ("secuencia",)


@dataclass(frozen=True)
class Rule:
    """One quality expectation over a dataset."""

    rule_id: str
    dimension: str
    severity: str
    condition: str


def is_date(column: str) -> bool:
    """Source date columns follow the fecha_ prefix convention."""
    return column.startswith("fecha_")


def _generic_rules(dataset: str) -> Tuple[Rule, ...]:
    """Completeness and format rules derived from the data contract."""
    contract = CONTRACTS[dataset]
    rules = [
        Rule(f"COMPLETITUD_{c}", "COMPLETITUD", BLOQUEO, f"_origen.{c} IS NULL")
        for c in contract.critical
    ]
    rules += [
        Rule(
            f"FORMATO_{c}",
            "VALIDEZ",
            BLOQUEO if c in contract.critical else ADVERTENCIA,
            f"_origen.{c} IS NOT NULL AND {c} IS NULL",
        )
        for c in contract.columns
        if is_date(c) or c in AMOUNT_COLUMNS + INTEGER_COLUMNS
    ]
    rules.append(Rule("DUPLICADO_NEGOCIO", "UNICIDAD", BLOQUEO, "_duplicado_negocio"))
    return tuple(rules)


def _negative(column: str) -> Rule:
    # Possible refund or recovery: pending confirmation from the business
    return Rule(f"NEGATIVO_{column}", "VALIDEZ", BLOQUEO, f"{column} < 0")


_POLICY_CHILD = (
    Rule("SIN_POLIZA", "INTEGRIDAD", BLOQUEO, "poliza_id IS NOT NULL AND NOT _ref_existe"),
    Rule("POLIZA_EN_CUARENTENA", "INTEGRIDAD", ADVERTENCIA, "_ref_existe AND NOT _ref_valida"),
)


def _outside_coverage(column: str) -> Rule:
    return Rule(
        "FUERA_DE_VIGENCIA",
        "CONSISTENCIA",
        ADVERTENCIA,
        f"{column} < _vigencia_inicio OR {column} >= _vigencia_fin",
    )


_SPECIFIC: Dict[str, Tuple[Rule, ...]] = {
    "clientes": (
        Rule("SIN_DOCUMENTO", "COMPLETITUD", ADVERTENCIA, "numero_documento IS NULL"),
        Rule("DOCUMENTO_COMPARTIDO", "UNICIDAD", ADVERTENCIA, "_documento_compartido"),
    ),
    "polizas": (
        _negative("prima"),
        Rule(
            "VIGENCIA_INVALIDA",
            "CONSISTENCIA",
            BLOQUEO,
            "fecha_fin_vigencia <= fecha_inicio_vigencia",
        ),
        Rule("MONEDA_NO_SOPORTADA", "VALIDEZ", BLOQUEO, "moneda <> 'COP'"),
        Rule(
            "DOMINIO_estado",
            "VALIDEZ",
            ADVERTENCIA,
            "estado NOT IN ('Vigente', 'Vencida', 'Cancelada', 'Renovada')",
        ),
        Rule(
            "SIN_CLIENTE",
            "INTEGRIDAD",
            ADVERTENCIA,  # the premium is real even if the customer is unknown
            "cliente_id IS NOT NULL AND NOT _ref_existe",
        ),
    ),
    "recaudos": (
        _negative("valor"),
        Rule(
            "DOMINIO_estado_transaccion",
            "VALIDEZ",
            ADVERTENCIA,
            "estado_transaccion NOT IN ('Aplicado', 'Pendiente', 'Reversado', 'Rechazado')",
        ),
        *_POLICY_CHILD,
        _outside_coverage("fecha_pago"),
    ),
    "siniestros": (
        _negative("valor_pagado"),
        _negative("valor_reserva"),
        Rule("SIN_ESTADO", "COMPLETITUD", ADVERTENCIA, "estado IS NULL"),
        Rule(
            "AVISO_ANTES_DE_OCURRENCIA",
            "CONSISTENCIA",
            ADVERTENCIA,
            "fecha_aviso < fecha_ocurrencia",
        ),
        Rule("AVISO_FUTURO", "CONSISTENCIA", ADVERTENCIA, "fecha_aviso > _fecha_corte"),
        *_POLICY_CHILD,
        _outside_coverage("fecha_ocurrencia"),
    ),
    "movimientos": (
        Rule("SIN_ENTIDAD", "INTEGRIDAD", BLOQUEO, "id_entidad IS NOT NULL AND NOT _ref_existe"),
        Rule(
            "RECEPCION_TARDIA",
            "OPORTUNIDAD",
            ADVERTENCIA,
            f"datediff(fecha_ingesta, fecha_evento) > {LATE_EVENT_DAYS}",
        ),
        Rule(
            "EVENTO_POSTERIOR_A_INGESTA", "CONSISTENCIA", ADVERTENCIA, "fecha_evento > fecha_ingesta"
        ),
        _outside_coverage("fecha_evento"),  # only policy events: the others have no coverage
    ),
}

RULES: Dict[str, Tuple[Rule, ...]] = {d: _generic_rules(d) + _SPECIFIC[d] for d in CONTRACTS}
