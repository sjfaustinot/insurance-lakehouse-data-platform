"""Idempotent Delta writes."""
from pyspark.sql import DataFrame


def replace_slice(df: DataFrame, table: str, predicate: str) -> None:
    """Replace only the rows matching the predicate; create the table if needed."""
    writer = df.write.format("delta")
    if df.sparkSession.catalog.tableExists(table):
        (
            writer.mode("overwrite")
            .option("replaceWhere", predicate)
            .option("mergeSchema", "true")  # accept new columns
            .saveAsTable(table)
        )
    else:
        writer.saveAsTable(table)


def replace_table(df: DataFrame, table: str) -> None:
    """Replace the whole table in one atomic commit; readers never see partial data."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
