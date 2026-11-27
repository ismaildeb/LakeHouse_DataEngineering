"""
src/bronze/ingest.py
--------------------
Bronze layer: CSV → Parquet (no transformations, faithful mirror of source).

Responsibility
--------------
Read every Olist CSV from data/raw/, convert it to Parquet under data/bronze/,
one sub-folder per table.

Key design choices:
  - inferSchema=False : we keep all values as strings in Bronze.
    Reason: the Bronze layer must be an exact replica of the source.
    If Spark guessed a wrong type (e.g. parsing "2017-10-02" as a Date with
    the wrong timezone), we would lose information silently.
    Type casting happens in Silver where we control it explicitly.

  - mode="overwrite" : makes the job idempotent.
    Re-running it replaces existing Parquet files. No duplicates.

  - Parquet + Snappy: columnar format, ~5–10x compression vs CSV, natively
    supported by Spark, Pandas, DuckDB, and every modern data tool.

Usage (from project root, inside a container or local PySpark env):
  python -m src.bronze.ingest
"""

import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session, stop_spark_session

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Table catalogue: maps table name → CSV filename
# If Kaggle ever renames a file, only this dict needs updating.
# ---------------------------------------------------------------------------
TABLES: dict[str, str] = {
    "customers":                       "olist_customers_dataset.csv",
    "geolocation":                     "olist_geolocation_dataset.csv",
    "order_items":                     "olist_order_items_dataset.csv",
    "order_payments":                  "olist_order_payments_dataset.csv",
    "order_reviews":                   "olist_order_reviews_dataset.csv",
    "orders":                          "olist_orders_dataset.csv",
    "products":                        "olist_products_dataset.csv",
    "sellers":                         "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}


def ingest_table(
    spark: SparkSession,
    table_name: str,
    csv_path: str,
    output_dir: str,
) -> DataFrame:
    """
    Read one CSV file and write it as Parquet.

    Parameters
    ----------
    spark      : active SparkSession
    table_name : logical name (used as output folder name)
    csv_path   : absolute path to the source CSV
    output_dir : root Bronze directory (e.g. /opt/project/data/bronze)

    Returns
    -------
    DataFrame  – the ingested data (useful for unit tests)

    Raises
    ------
    FileNotFoundError if the CSV is missing
    """
    if not Path(csv_path).exists():
        raise FileNotFoundError(
            f"CSV not found: {csv_path}\n"
            f"Make sure you downloaded the Kaggle dataset and placed the files "
            f"in data/raw/ before running the Bronze ingestion."
        )

    logger.info("Ingesting table='%s' from '%s'", table_name, csv_path)

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")   # keep everything as StringType in Bronze
        .option("encoding", "UTF-8")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(csv_path)
    )

    row_count = df.count()
    col_count = len(df.columns)
    logger.info(
        "Table '%s': %d rows, %d columns → writing Parquet",
        table_name, row_count, col_count,
    )

    output_path = os.path.join(output_dir, table_name)

    (
        df.write
        .mode("overwrite")               # idempotent: safe to re-run
        .parquet(output_path)
    )

    logger.info("Bronze Parquet written to '%s'", output_path)
    return df


def run_bronze_ingestion(
    raw_dir: str | None = None,
    bronze_dir: str | None = None,
) -> dict[str, int]:
    """
    Run the full Bronze ingestion: all tables in TABLES catalogue.

    Parameters
    ----------
    raw_dir    : path to data/raw/   (defaults to RAW_DATA_PATH env var)
    bronze_dir : path to data/bronze/ (defaults to BRONZE_PATH env var)

    Returns
    -------
    dict mapping table_name → row_count  (useful for logging / tests)
    """
    raw_dir    = raw_dir    or os.getenv("RAW_DATA_PATH",  "data/raw")
    bronze_dir = bronze_dir or os.getenv("BRONZE_PATH",    "data/bronze")

    logger.info("=== Bronze Ingestion START ===")
    logger.info("Source      : %s", raw_dir)
    logger.info("Destination : %s", bronze_dir)

    spark = get_spark_session(app_name="Bronze_Ingestion")
    results: dict[str, int] = {}

    try:
        for table_name, filename in TABLES.items():
            csv_path = os.path.join(raw_dir, filename)
            try:
                df = ingest_table(spark, table_name, csv_path, bronze_dir)
                results[table_name] = df.count()
            except FileNotFoundError as exc:
                # Log the error but continue with the other tables.
                # The DAG will handle mandatory vs optional tables.
                logger.error("SKIPPED – %s", exc)
                results[table_name] = -1   # sentinel: -1 means file missing

    finally:
        stop_spark_session(spark)

    # Summary
    logger.info("=== Bronze Ingestion COMPLETE ===")
    for name, count in results.items():
        status = f"{count:,} rows" if count >= 0 else "MISSING"
        logger.info("  %-45s %s", name, status)

    return results


# ---------------------------------------------------------------------------
# Entry point – allows running as: python -m src.bronze.ingest
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    summary = run_bronze_ingestion()
    missing = [t for t, c in summary.items() if c < 0]
    if missing:
        logger.error("Missing files: %s", missing)
        sys.exit(1)
    logger.info("All tables ingested successfully.")
