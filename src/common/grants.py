"""Read-only access for the reviewers, following least privilege."""
import re
from typing import List

from pyspark.sql import SparkSession

from src.common.config import PipelineConfig

# bronze_clientes, silver_clientes and silver_cuarentena are left out on purpose: personal data
READABLE_TABLES = (
    "bronze_polizas", "bronze_recaudos", "bronze_siniestros", "bronze_movimientos",
    "silver_polizas", "silver_recaudos", "silver_siniestros", "silver_movimientos",
    "gold_poliza_360", "gold_siniestralidad_mensual", "gold_calidad_pipeline", "ctl_ejecuciones",
)
READABLE_VIEWS = (
    "vw_clientes_enmascarado", "vw_cuarentena", "vw_prima_mensual", "vw_discrepancias",
    "vw_ultima_ejecucion_exitosa",
)
FUNCTIONS = ("fn_enmascarar", "fn_enmascarar_correo")
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+")


def parse_emails(text: str) -> List[str]:
    """Split a comma separated list. Fails before any GRANT if one e-mail is not valid."""
    emails = [e.strip() for e in text.split(",") if e.strip()]
    if not emails:
        raise ValueError("Write at least one e-mail in the 'correos' parameter")
    invalid = [e for e in emails if not _EMAIL.fullmatch(e)]
    if invalid:
        raise ValueError(f"Invalid e-mails: {invalid}. Separate them with commas")
    return list(dict.fromkeys(emails))


def reader_grants(email: str, config: PipelineConfig) -> List[str]:
    """Every GRANT one reviewer needs: read only, without customers' personal data tables."""
    schema = f"{config.catalogo}.{config.esquema}"
    grants = [
        f"USE CATALOG ON CATALOG {config.catalogo}",
        f"USE SCHEMA ON SCHEMA {schema}",
        f"READ VOLUME ON VOLUME {schema}.volume1",
        *[f"EXECUTE ON FUNCTION {config.table(name)}" for name in FUNCTIONS],
        *[f"SELECT ON TABLE {config.table(name)}" for name in READABLE_TABLES],
        *[f"SELECT ON VIEW {config.table(name)}" for name in READABLE_VIEWS],
    ]
    return [f"GRANT {grant} TO `{email}`" for grant in grants]


def grant_read_access(spark: SparkSession, email: str, config: PipelineConfig) -> int:
    """Run the grants of one reviewer and return how many were applied. Safe to repeat."""
    statements = reader_grants(email, config)
    for statement in statements:
        try:
            spark.sql(statement)
        except Exception as exc:
            if "PRINCIPAL_DOES_NOT_EXIST" in str(exc):
                raise ValueError(f"{email} is not in the workspace. Invite the user first") from exc
            raise RuntimeError(f"Grant failed: {statement}") from exc
    return len(statements)
