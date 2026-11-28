"""
Silver layer transformations for the Olist datasets.

The functions in this module read Bronze Parquet tables and write typed,
deduplicated and trimmed Parquet tables to the Silver zone.
"""

import os
import sys
from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
)

from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session, stop_spark_session

logger = get_logger(__name__)

TABLES = (
    "customers",
    "geolocation",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "products",
    "sellers",
    "product_category_name_translation",
)


def trim_and_null_blank(df: DataFrame) -> DataFrame:
    """Trim string columns and convert blank strings to null."""
    for column in df.columns:
        if df.schema[column].dataType.simpleString() == "string":
            df = df.withColumn(column, F.trim(F.col(column)))
            df = df.withColumn(
                column,
                F.when(F.col(column) == "", None).otherwise(F.col(column)),
            )
    return df


def convert_existing_columns(
    df: DataFrame,
    columns: Iterable[str],
    data_type,
) -> DataFrame:
    """Cast only columns present in the DataFrame."""
    for column in columns:
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(data_type))
    return df


def drop_duplicate_rows(
    df: DataFrame,
    subset: Iterable[str],
) -> tuple[DataFrame, int]:
    """Keep the lexicographically first complete row for each key.

    Ordering by every column makes conflicting duplicates deterministic and
    independent of Spark partitioning. Null values sort last.
    """
    subset = tuple(subset)
    before = df.count()
    rank_column = "_silver_row_number"
    while rank_column in df.columns:
        rank_column = f"_{rank_column}"

    window = Window.partitionBy(*subset).orderBy(
        *[F.col(column).asc_nulls_last() for column in df.columns]
    )
    ranked = df.withColumn(rank_column, F.row_number().over(window))
    result = (
        ranked.where(F.col(rank_column) == 1)
        .drop(rank_column)
        .select(*df.columns)
    )
    after = result.count()
    return result, before - after


def normalize_location_columns(
    df: DataFrame,
    city_col: str,
    state_col: str,
) -> DataFrame:
    """Normalize city names to lowercase and state codes to uppercase."""
    if city_col in df.columns:
        df = df.withColumn(city_col, F.lower(F.col(city_col)))
    if state_col in df.columns:
        df = df.withColumn(state_col, F.upper(F.col(state_col)))
    return df


def customers_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = normalize_location_columns(df, "customer_city", "customer_state")
    df = df.dropna(subset=["customer_id"])
    df, duplicates = drop_duplicate_rows(df, ["customer_id"])
    return df, {"duplicates": duplicates}


def geolocation_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = normalize_location_columns(df, "geolocation_city", "geolocation_state")
    df = df.withColumn("geolocation_lat", F.col("geolocation_lat").cast(DoubleType()))
    df = df.withColumn("geolocation_lng", F.col("geolocation_lng").cast(DoubleType()))
    df = df.dropna(subset=["geolocation_zip_code_prefix"])
    df, duplicates = drop_duplicate_rows(
        df,
        [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
    )
    return df, {"duplicates": duplicates}


def order_items_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = convert_existing_columns(df, ("order_item_id",), IntegerType())
    df = convert_existing_columns(df, ("price", "freight_value"), DoubleType())
    if "shipping_limit_date" in df.columns:
        df = df.withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
    df = df.dropna(subset=["order_id", "order_item_id"])
    df, duplicates = drop_duplicate_rows(df, ["order_id", "order_item_id"])
    return df, {"duplicates": duplicates}


def order_payments_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = df.withColumn("payment_sequential", F.col("payment_sequential").cast(IntegerType()))
    df = df.withColumn("payment_installments", F.col("payment_installments").cast(IntegerType()))
    df = df.withColumn(
        "payment_installments",
        F.when(
            F.col("payment_installments") >= 1,
            F.col("payment_installments"),
        ),
    )
    df = df.withColumn("payment_value", F.col("payment_value").cast(DoubleType()))
    df = df.dropna(subset=["order_id", "payment_sequential"])
    df, duplicates = drop_duplicate_rows(df, ["order_id", "payment_sequential"])
    return df, {"duplicates": duplicates}


def order_reviews_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = convert_existing_columns(df, ("review_score",), IntegerType())
    for column in (
        "review_creation_date",
        "review_answer_timestamp",
    ):
        if column in df.columns:
            df = df.withColumn(column, F.to_timestamp(column))
    df = df.dropna(subset=["review_id", "order_id"])
    df, duplicates = drop_duplicate_rows(df, ["review_id", "order_id"])
    return df, {"duplicates": duplicates}


def orders_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    for column in (
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ):
        if column in df.columns:
            df = df.withColumn(column, F.to_timestamp(column))
    df = df.dropna(subset=["order_id"])
    df, duplicates = drop_duplicate_rows(df, ["order_id"])
    return df, {"duplicates": duplicates}


def products_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = convert_existing_columns(
        df,
        (
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
        ),
        IntegerType(),
    )
    df = convert_existing_columns(
        df,
        (
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ),
        DoubleType(),
    )
    df = df.dropna(subset=["product_id"])
    df, duplicates = drop_duplicate_rows(df, ["product_id"])
    return df, {"duplicates": duplicates}


def sellers_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = normalize_location_columns(df, "seller_city", "seller_state")
    df = df.dropna(subset=["seller_id"])
    df, duplicates = drop_duplicate_rows(df, ["seller_id"])
    return df, {"duplicates": duplicates}


def category_translation_silver(df: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    df = trim_and_null_blank(df)
    df = df.dropna(subset=["product_category_name"])
    df, duplicates = drop_duplicate_rows(df, ["product_category_name"])
    return df, {"duplicates": duplicates}


TRANSFORMATIONS = {
    "customers": customers_silver,
    "geolocation": geolocation_silver,
    "order_items": order_items_silver,
    "order_payments": order_payments_silver,
    "order_reviews": order_reviews_silver,
    "orders": orders_silver,
    "products": products_silver,
    "sellers": sellers_silver,
    "product_category_name_translation": category_translation_silver,
}


def clean_table(
    spark: SparkSession,
    table_name: str,
    bronze_dir: str,
    silver_dir: str,
) -> tuple[int, dict[str, int]]:
    """Clean one Bronze table and overwrite it in the Silver zone."""
    if table_name not in TRANSFORMATIONS:
        raise ValueError(f"Unknown Silver table: {table_name}")

    bronze_path = Path(bronze_dir) / table_name
    if not bronze_path.exists():
        raise FileNotFoundError(f"Bronze table not found: {bronze_path}")

    df = spark.read.parquet(str(bronze_path))
    original_count = df.count()
    df, metrics = TRANSFORMATIONS[table_name](df)
    final_count = df.count()

    output_path = Path(silver_dir) / table_name
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(output_path))

    logger.info(
        "Table '%s': %d -> %d rows | duplicates=%d",
        table_name,
        original_count,
        final_count,
        metrics["duplicates"],
    )
    return final_count, metrics


def run_silver_transformation(
    bronze_dir: str | None = None,
    silver_dir: str | None = None,
) -> dict[str, dict[str, int]]:
    bronze_dir = bronze_dir or os.getenv("BRONZE_PATH", "data/bronze")
    silver_dir = silver_dir or os.getenv("SILVER_PATH", "data/silver")

    spark = get_spark_session(
        app_name="Silver_Cleaning",
        master_url=os.getenv(
            "SPARK_SILVER_MASTER", os.getenv("SPARK_MASTER_URL", "local[2]")
        ),
    )
    results: dict[str, dict[str, int]] = {}
    try:
        for table_name in TABLES:
            try:
                final_count, metrics = clean_table(
                    spark,
                    table_name,
                    bronze_dir,
                    silver_dir,
                )
                results[table_name] = {"rows": final_count, **metrics}
            except FileNotFoundError as exc:
                logger.error("SKIPPED - %s", exc)
                results[table_name] = {"rows": -1, "duplicates": -1}
    finally:
        stop_spark_session(spark)
    return results


if __name__ == "__main__":
    selected_table = os.getenv("SILVER_TABLE")
    if selected_table:
        if selected_table not in TABLES:
            logger.error("Unknown Silver table: %s", selected_table)
            sys.exit(1)
        bronze_dir = os.getenv("BRONZE_PATH", "data/bronze")
        silver_dir = os.getenv("SILVER_PATH", "data/silver")
        spark = get_spark_session(
            app_name=f"Silver_{selected_table}",
            master_url=os.getenv(
                "SPARK_SILVER_MASTER", os.getenv("SPARK_MASTER_URL", "local[2]")
            ),
        )
        try:
            final_count, metrics = clean_table(
                spark,
                selected_table,
                bronze_dir,
                silver_dir,
            )
            logger.info(
                "Table '%s': %d rows | duplicates=%d",
                selected_table,
                final_count,
                metrics["duplicates"],
            )
        finally:
            stop_spark_session(spark)
    else:
        summary = run_silver_transformation()
        missing = [name for name, metrics in summary.items() if metrics["rows"] < 0]
        if missing:
            logger.error("Missing Bronze tables: %s", missing)
            sys.exit(1)
