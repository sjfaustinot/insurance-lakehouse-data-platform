"""Bronze ingestion: faithful text copy of the source plus ingestion metadata."""
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.logging_utils import get_logger
from src.quality.contracts import CONTRACTS, ContractError, SchemaDrift, check_header


@dataclass(frozen=True)
class IngestionResult:
    """Outcome of loading one dataset into Bronze."""

    dataset: str
    table: str
    rows: int
    drift: SchemaDrift


def read_source(spark: SparkSession, path: str) -> DataFrame:
    """Read a source CSV keeping every column as text."""
    return (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("quote", '"')
        .option("escape", '"')  # the JSON payload doubles its inner quotes
        .option("encoding", "UTF-8")
        .option("inferSchema", False)
        .csv(path)
    )


def add_metadata(df: DataFrame, config: PipelineConfig) -> DataFrame:
    """Add lineage columns. The hash covers source columns only, in a stable order."""
    source_columns = sorted(df.columns)
    return df.select(
        "*",
        F.col("_metadata.file_path").alias("_archivo_origen"),
        F.current_timestamp().alias("_ts_ingesta"),
        F.lit(config.run_id).alias("_run_id"),
        F.lit(config.fecha_corte).cast("date").alias("_fecha_corte"),
        # to_json keeps column names, so a NULL never collides with a shifted value
        F.sha2(F.to_json(F.struct(*source_columns)), 256).alias("_hash_fila"),
    )


def write_bronze(df: DataFrame, table: str, config: PipelineConfig) -> None:
    """Replace only this cutoff date, so a rerun never duplicates rows."""
    writer = df.write.format("delta")
    if df.sparkSession.catalog.tableExists(table):
        (
            writer.mode("overwrite")
            .option("replaceWhere", f"_fecha_corte = '{config.fecha_corte.isoformat()}'")
            .option("mergeSchema", "true")  # accept new source columns
            .saveAsTable(table)
        )
    else:
        writer.saveAsTable(table)


def validate_source(spark: SparkSession, dataset: str, config: PipelineConfig) -> SchemaDrift:
    """Check that the file is readable, not empty and compliant with its contract."""
    path = config.source_path(dataset)
    try:
        df = read_source(spark, path)
        is_empty = df.limit(1).count() == 0
    except Exception as exc:
        raise ContractError(f"{dataset}: cannot read {path}") from exc
    if is_empty:
        raise ContractError(f"{dataset}: {path} has no rows")
    return check_header(CONTRACTS[dataset], df.columns)


def ingest_dataset(spark: SparkSession, dataset: str, config: PipelineConfig) -> IngestionResult:
    """Validate and load one dataset into its Bronze table."""
    logger = get_logger("bronze", config.run_id)
    drift = validate_source(spark, dataset, config)
    if drift.new_columns or drift.missing_optional:
        logger.warning(
            "%s schema drift: new=%s missing=%s", dataset, drift.new_columns, drift.missing_optional
        )
    table = config.table(f"bronze_{dataset}")
    write_bronze(add_metadata(read_source(spark, config.source_path(dataset)), config), table, config)
    rows = spark.table(table).where(F.col("_fecha_corte") == F.lit(config.fecha_corte)).count()
    logger.info("%s loaded: %s rows into %s", dataset, rows, table)
    return IngestionResult(dataset, table, rows, drift)
