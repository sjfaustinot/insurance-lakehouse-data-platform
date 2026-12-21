"""Pipeline configuration built from job parameters (no hardcoded paths or dates)."""
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

BOGOTA = ZoneInfo("America/Bogota")
VALID_MODES = ("incremental", "full")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,100}")  # it is written inside SQL filters


def previous_month_end(today: date) -> date:
    """Return the last day of the month before the given date."""
    return today.replace(day=1) - timedelta(days=1)


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable parameters shared by every task of one run."""

    fecha_corte: date
    modo: str
    catalogo: str
    esquema: str
    ruta_landing: str
    run_id: str
    umbral_cuarentena_pct: float = 5.0

    @classmethod
    def from_params(
        cls,
        fecha_corte: str = "",
        modo: str = "incremental",
        catalogo: str = "workspace",
        esquema: str = "default",
        ruta_landing: str = "",
        run_id: str = "",
        umbral_cuarentena_pct: str = "5",
        today: Optional[date] = None,
    ) -> "PipelineConfig":
        """Validate raw text parameters. An empty date means previous month end."""
        if modo not in VALID_MODES:
            raise ValueError(f"Invalid modo '{modo}'. Expected one of {VALID_MODES}")
        for name in (catalogo, esquema):
            if not _IDENTIFIER.fullmatch(name):
                raise ValueError(f"Invalid catalog or schema name: '{name}'")
        run_id = run_id or f"manual-{uuid.uuid4().hex[:12]}"
        if not _RUN_ID.fullmatch(run_id):
            raise ValueError(f"Invalid run_id '{run_id}'. Use letters, numbers, '-' and '_'")
        try:
            threshold = float(umbral_cuarentena_pct)
        except ValueError as exc:
            raise ValueError(f"Invalid umbral_cuarentena_pct: '{umbral_cuarentena_pct}'") from exc
        if not 0 <= threshold <= 100:
            raise ValueError(f"umbral_cuarentena_pct must be between 0 and 100, got {threshold}")
        if fecha_corte:
            try:
                cutoff = date.fromisoformat(fecha_corte)
            except ValueError as exc:
                raise ValueError(f"fecha_corte must be yyyy-MM-dd, got '{fecha_corte}'") from exc
        else:
            cutoff = previous_month_end(today or datetime.now(BOGOTA).date())
        return cls(
            fecha_corte=cutoff,
            modo=modo,
            catalogo=catalogo,
            esquema=esquema,
            ruta_landing=(ruta_landing or f"/Volumes/{catalogo}/{esquema}/volume1/landing").rstrip("/"),
            run_id=run_id,
            umbral_cuarentena_pct=threshold,
        )

    def table(self, name: str) -> str:
        """Return the fully qualified table name."""
        return f"{self.catalogo}.{self.esquema}.{name}"

    def source_path(self, dataset: str) -> str:
        """Return the landing path of a dataset for this cutoff date."""
        return f"{self.ruta_landing}/fecha_corte={self.fecha_corte.isoformat()}/{dataset}.csv"
