"""Logging with execution context."""
import logging


def get_logger(name: str, run_id: str) -> logging.LoggerAdapter:
    """Return a logger that adds the run id to every message."""
    logger = logging.getLogger(f"pipeline.{name}")
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s run_id=%(run_id)s | %(message)s")
        )
        logger.addHandler(handler)
        logger.propagate = False
    logger.setLevel(logging.INFO)
    return logging.LoggerAdapter(logger, {"run_id": run_id})
