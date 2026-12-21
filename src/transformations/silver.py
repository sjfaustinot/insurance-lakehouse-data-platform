"""Silver: typed, validated and deduplicated current state of each entity."""
from dataclasses import dataclass, replace
from typing import List

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.config import PipelineConfig
from src.common.logging_utils import get_logger
from src.quality.contracts import CONTRACTS, SourceContract
from src.quality.engine import TOTAL_RULE, count_violations, evaluate, write_quarantine, write_results
from src.quality.rules import AMOUNT_COLUMNS, INTEGER_COLUMNS, RULES, is_date
from src.transformations.deduplicate import keep_latest
from src.transformations.standardize import parse_date

# Parents first: children are checked against them
PROCESS_ORDER = ("clientes", "polizas", "recaudos", "siniestros", "movimientos")
KEY_COLUMNS = ("cliente_id", "poliza_id", "recaudo_id", "siniestro_id", "evento_id", "id_entidad")
METADATA = ("_archivo_origen", "_ts_ingesta", "_run_id", "_fecha_corte", "_hash_fila")
PAYLOAD_FIELDS = ("estado_origen", "estado_destino", "usuario_proceso")


@dataclass(frozen=True)
class SilverResult:
    """Row balance of one dataset: received = accepted + rejected + duplicates + superseded."""

    dataset: str
    received: int
    accepted: int
    rejected: int
    exact_duplicates: int
    superseded: int


def version_column(contract: SourceContract) -> str:
    """Column that tells which version of a record is newer."""
    return "fecha_actualizacion" if "fecha_actualizacion" in contract.columns else "fecha_ingesta"


def normalize_key(column: Column) -> Column:
    """Conform keys so the same id always matches across sources."""
    return F.upper(F.trim(column))


def _typed(column: str) -> Column:
    if is_date(column):
        return parse_date(column)
    if column in AMOUNT_COLUMNS:
        return F.expr(f"try_cast(trim({column}) AS decimal(18,2))")
    if column in INTEGER_COLUMNS:
        return F.expr(f"try_cast(trim({column}) AS int)")
    text = F.trim(F.col(column))
    text = F.when(text != "", text)
    return normalize_key(text) if column in KEY_COLUMNS else text


def standardize(bronze: DataFrame, contract: SourceContract) -> DataFrame:
    """Convert types and keep the original text in _origen for traceability."""
    for column in contract.columns:
        if column not in bronze.columns:  # optional column missing in the source
            bronze = bronze.withColumn(column, F.lit(None).cast("string"))
    originals = [
        F.when(F.trim(F.col(c)) != "", F.col(c)).alias(c) for c in contract.columns
    ]
    # typed values make "2025/01/02" equal to "2025-01-02"; unreadable ones keep their text
    content = [
        F.coalesce(F.col(c).cast("string"), F.col(f"_origen.{c}")).alias(c)
        for c in contract.columns
        if c != contract.key
    ]
    return bronze.select(
        F.struct(*originals).alias("_origen"),
        *[_typed(c).alias(c) for c in contract.columns],
        *METADATA,
    ).select(
        "*",
        # rows without key keep their own identity, so they are never merged together
        F.coalesce(F.col(contract.key), F.col("_hash_fila")).alias("_clave"),
        F.sha2(F.to_json(F.struct(*content)), 256).alias("_hash_contenido"),
    )


def flag_business_duplicates(df: DataFrame) -> DataFrame:
    """Flag rows equal to another one except for the key. The lowest key is the original."""
    same_content = Window.partitionBy("_hash_contenido")
    return df.withColumn(
        "_duplicado_negocio", F.col("_clave") != F.min("_clave").over(same_content)
    )


def known_ids(spark: SparkSession, dataset: str, config: PipelineConfig) -> DataFrame:
    """Every id ever received up to the cutoff, including quarantined ones."""
    key = CONTRACTS[dataset].key
    return (
        spark.table(config.table(f"bronze_{dataset}"))
        .where(F.col("_fecha_corte") <= F.lit(config.fecha_corte))
        .select(normalize_key(F.col(key)).alias("_ref_id"))
        .where("_ref_id IS NOT NULL")
        .distinct()
    )


def _with_existence(df: DataFrame, ids: DataFrame, condition: Column) -> DataFrame:
    return df.join(ids.withColumn("_hit", F.lit(True)), condition, "left").withColumn(
        "_ref_existe", F.coalesce("_hit", F.lit(False))
    )


def add_references(
    spark: SparkSession, df: DataFrame, dataset: str, config: PipelineConfig
) -> DataFrame:
    """Add the helper columns the integrity and consistency rules need."""

    def valid_policies() -> DataFrame:
        return spark.table(config.table("silver_polizas")).select(
            F.col("poliza_id").alias("_poliza_valida"),
            F.col("fecha_inicio_vigencia").alias("_vigencia_inicio"),
            F.col("fecha_fin_vigencia").alias("_vigencia_fin"),
        )

    if dataset == "clientes":
        same_document = Window.partitionBy("tipo_documento", "numero_documento")
        return df.withColumn(
            "_documento_compartido",
            F.col("numero_documento").isNotNull()
            & (F.size(F.collect_set("_hash_contenido").over(same_document)) > 1),
        )
    if dataset == "polizas":
        ids = known_ids(spark, "clientes", config)
        return _with_existence(df, ids, F.col("cliente_id") == F.col("_ref_id"))
    if dataset == "movimientos":
        entities = None
        for name, source in (
            ("CLIENTE", "clientes"),
            ("POLIZA", "polizas"),
            ("RECAUDO", "recaudos"),
            ("SINIESTRO", "siniestros"),
        ):
            ids = known_ids(spark, source, config).withColumn("_ref_entidad", F.lit(name))
            entities = ids if entities is None else entities.unionByName(ids)
        df = _with_existence(
            df,
            entities,
            (F.col("id_entidad") == F.col("_ref_id")) & (F.col("entidad") == F.col("_ref_entidad")),
        )
        return df.join(
            valid_policies(),
            (F.col("entidad") == "POLIZA") & (F.col("id_entidad") == F.col("_poliza_valida")),
            "left",
        )
    df = _with_existence(
        df, known_ids(spark, "polizas", config), F.col("poliza_id") == F.col("_ref_id")
    )
    return df.join(
        valid_policies(), F.col("poliza_id") == F.col("_poliza_valida"), "left"
    ).withColumn("_ref_valida", F.col("_poliza_valida").isNotNull())


def merge_silver(
    accepted: DataFrame, dataset: str, config: PipelineConfig, rebuild: bool = False
) -> None:
    """Upsert by key. A rerun of the same cutoff leaves the same final state."""
    spark = accepted.sparkSession
    contract = CONTRACTS[dataset]
    table = config.table(f"silver_{dataset}")
    if rebuild or not spark.catalog.tableExists(table):
        (
            accepted.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
        return
    version = version_column(contract)
    newer = (
        f"s.{version} > t.{version} OR s._fecha_corte = t._fecha_corte "
        f"OR (s.{version} = t.{version} AND s._fecha_corte > t._fecha_corte)"
    )
    source_view = f"accepted_{dataset}"
    accepted.createOrReplaceTempView(source_view)
    spark.sql(
        f"""
        MERGE INTO {table} AS t
        USING {source_view} AS s
        ON t.{contract.key} = s.{contract.key}
        WHEN MATCHED AND ({newer}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        -- rows of this cutoff that are no longer valid after a corrected reload
        WHEN NOT MATCHED BY SOURCE
            AND t._fecha_corte = DATE'{config.fecha_corte.isoformat()}' THEN DELETE
        """
    )
    spark.catalog.dropTempView(source_view)


def process_dataset(
    spark: SparkSession, dataset: str, config: PipelineConfig, rebuild: bool = False
) -> SilverResult:
    """Run standardization, rules, quarantine and merge for one dataset and cutoff."""
    contract, rules = CONTRACTS[dataset], RULES[dataset]
    bronze = spark.table(config.table(f"bronze_{dataset}")).where(
        F.col("_fecha_corte") == F.lit(config.fecha_corte)
    )
    if bronze.limit(1).count() == 0:
        raise ValueError(
            f"bronze_{dataset} has no rows for fecha_corte={config.fecha_corte}. "
            "Run 01_bronze with the same fecha_corte first."
        )
    typed = standardize(bronze, contract)
    # _hash_fila breaks ties between versions with the same timestamp
    latest = keep_latest(typed, ["_clave"], [version_column(contract), "_hash_fila"])
    evaluated = evaluate(
        add_references(spark, flag_business_duplicates(latest), dataset, config), rules
    )

    sizes = typed.agg(
        F.count("*").alias("received"),
        F.countDistinct("_hash_fila").alias("distinct_rows"),
        F.countDistinct("_clave").alias("distinct_keys"),
    ).first()
    counts = count_violations(evaluated, rules)
    counts["DUPLICADO_EXACTO"] = sizes["received"] - sizes["distinct_rows"]
    counts["VERSION_ANTERIOR"] = sizes["distinct_rows"] - sizes["distinct_keys"]

    write_quarantine(evaluated, dataset, contract.key, config)
    write_results(spark, dataset, rules, counts, sizes["received"], config)

    payload = (
        [F.get_json_object("payload", f"$.{f}").alias(f) for f in PAYLOAD_FIELDS]
        if dataset == "movimientos"
        else []
    )
    accepted = evaluated.where(F.size("_bloqueos") == 0).select(
        *contract.columns, *payload, "_advertencias", *METADATA
    )
    merge_silver(accepted, dataset, config, rebuild)

    return SilverResult(
        dataset=dataset,
        received=sizes["received"],
        accepted=sizes["distinct_keys"] - counts[TOTAL_RULE],
        rejected=counts[TOTAL_RULE],
        exact_duplicates=counts["DUPLICADO_EXACTO"],
        superseded=counts["VERSION_ANTERIOR"],
    )


def cutoffs_to_process(spark: SparkSession, config: PipelineConfig) -> List:
    """Only the current cutoff, or every one available in Bronze for a full rebuild."""
    if config.modo == "incremental":
        return [config.fecha_corte]
    rows = (
        spark.table(config.table("bronze_polizas"))
        .where(F.col("_fecha_corte") <= F.lit(config.fecha_corte))
        .select("_fecha_corte")
        .distinct()
        .orderBy("_fecha_corte")
        .collect()
    )
    return [r["_fecha_corte"] for r in rows]


def run_silver(spark: SparkSession, config: PipelineConfig) -> List[SilverResult]:
    """Build every Silver table for the configured mode."""
    logger = get_logger("silver", config.run_id)
    results: List[SilverResult] = []
    for position, cutoff in enumerate(cutoffs_to_process(spark, config)):
        rebuild = config.modo == "full" and position == 0
        for dataset in PROCESS_ORDER:
            result = process_dataset(spark, dataset, replace(config, fecha_corte=cutoff), rebuild)
            logger.info("cutoff=%s %s", cutoff, result)
            results.append(result)
    return results
