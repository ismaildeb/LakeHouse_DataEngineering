"""
Build and load the Olist Gold star schema.

The transformations read Silver Parquet tables, create the five star-model
tables, and load them through Spark JDBC into staging before one atomic
PostgreSQL publication.
"""

import os
import sys
from pathlib import Path

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session, stop_spark_session

logger = get_logger(__name__)

GOLD_TABLES = (
    "dim_customer",
    "dim_product",
    "dim_seller",
    "dim_date",
    "fact_order_items",
)
STAGING_SCHEMA = "olist_staging"


def date_key(col):
    return F.when(col.isNull(), None).otherwise(F.date_format(col, "yyyyMMdd").cast("int"))


def build_dim_customer(spark: SparkSession, silver_dir: str) -> DataFrame:
    return (
        spark.read.parquet(str(Path(silver_dir) / "customers"))
        .select(
            F.col("customer_id").alias("customer_key"),
            "customer_unique_id",
            F.col("customer_zip_code_prefix").alias("zip_code_prefix"),
            F.col("customer_city").alias("city"),
            F.col("customer_state").alias("state"),
        )
        .dropDuplicates(["customer_key"])
    )


def build_dim_product(spark: SparkSession, silver_dir: str) -> DataFrame:
    products = spark.read.parquet(str(Path(silver_dir) / "products"))
    translation = spark.read.parquet(
        str(Path(silver_dir) / "product_category_name_translation")
    )
    return (
        products.alias("p")
        .join(
            translation.alias("t"),
            F.col("p.product_category_name") == F.col("t.product_category_name"),
            "left",
        )
        .select(
            F.col("p.product_id").alias("product_key"),
            F.col("p.product_category_name").alias("category_name"),
            F.col("t.product_category_name_english").alias("category_name_english"),
            F.col("p.product_name_lenght").alias("name_length"),
            F.col("p.product_description_lenght").alias("description_length"),
            F.col("p.product_photos_qty").alias("photos_qty"),
            F.col("p.product_weight_g").cast("double").alias("weight_g"),
            F.col("p.product_length_cm").cast("double").alias("length_cm"),
            F.col("p.product_height_cm").cast("double").alias("height_cm"),
            F.col("p.product_width_cm").cast("double").alias("width_cm"),
        )
        .dropDuplicates(["product_key"])
    )


def build_dim_seller(spark: SparkSession, silver_dir: str) -> DataFrame:
    return (
        spark.read.parquet(str(Path(silver_dir) / "sellers"))
        .select(
            F.col("seller_id").alias("seller_key"),
            F.col("seller_zip_code_prefix").alias("zip_code_prefix"),
            F.col("seller_city").alias("city"),
            F.col("seller_state").alias("state"),
        )
        .dropDuplicates(["seller_key"])
    )


def build_dim_date(spark: SparkSession, silver_dir: str) -> DataFrame:
    orders = spark.read.parquet(str(Path(silver_dir) / "orders"))
    date_columns = (
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    )
    dates = None
    for column in date_columns:
        if column in orders.columns:
            frame = orders.select(F.to_date(F.col(column)).alias("full_date")).where(
                "full_date is not null"
            )
            dates = frame if dates is None else dates.unionByName(frame)
    if dates is None:
        return spark.createDataFrame([], "date_key int, full_date date")

    return (
        dates.dropDuplicates(["full_date"])
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("weekday_name", F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
        .select(
            "date_key",
            "full_date",
            "year",
            "month",
            "day",
            "month_name",
            "weekday_name",
            "is_weekend",
        )
    )


def build_fact_order_items(spark: SparkSession, silver_dir: str) -> DataFrame:
    orders = spark.read.parquet(str(Path(silver_dir) / "orders"))
    items = spark.read.parquet(str(Path(silver_dir) / "order_items"))
    reviews = spark.read.parquet(str(Path(silver_dir) / "order_reviews"))
    review_columns = [
        column
        for column in (
            "review_id",
            "order_id",
            "review_score",
            "review_creation_date",
            "review_answer_timestamp",
        )
        if column in reviews.columns
    ]
    review_order = [
        F.col(column).desc_nulls_last()
        for column in ("review_creation_date", "review_answer_timestamp")
        if column in review_columns
    ]
    review_order.extend(
        [
            F.col("review_id").asc(),
            F.col("review_score").desc_nulls_last(),
            F.to_json(
                F.struct(*[F.col(column) for column in review_columns])
            ).asc(),
        ]
    )
    review_window = Window.partitionBy("order_id").orderBy(*review_order)
    review_ranked = (
        reviews
        .select(*review_columns)
        .where(F.col("review_id").isNotNull())
        .withColumn("_review_rank", F.row_number().over(review_window))
        .where(F.col("_review_rank") == 1)
        .select("order_id", "review_score")
    )

    fact = (
        items.alias("i")
        .join(
            orders.select(
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ).alias("o"),
            "order_id",
            "left",
        )
        .join(review_ranked.alias("r"), "order_id", "left")
        .select(
            F.col("i.order_id").alias("order_id"),
            F.col("i.order_item_id").alias("order_item_id"),
            F.col("o.customer_id").alias("customer_key"),
            F.col("i.product_id").alias("product_key"),
            F.col("i.seller_id").alias("seller_key"),
            date_key(F.col("o.order_purchase_timestamp")).alias("purchase_date_key"),
            date_key(F.col("o.order_delivered_customer_date")).alias(
                "delivered_date_key"
            ),
            date_key(F.col("o.order_estimated_delivery_date")).alias(
                "estimated_delivery_date_key"
            ),
            F.col("o.order_status").alias("order_status"),
            F.col("i.price").cast("double").alias("price"),
            F.col("i.freight_value").cast("double").alias("freight_value"),
            (
                F.when(
                    F.col("o.order_delivered_customer_date").isNull()
                    | F.col("o.order_estimated_delivery_date").isNull(),
                    None,
                ).otherwise(
                    F.to_date("o.order_delivered_customer_date")
                    > F.to_date("o.order_estimated_delivery_date")
                )
            ).alias("is_late"),
            F.col("r.review_score").cast("int").alias("review_score"),
        )
        .dropDuplicates(["order_id", "order_item_id"])
    )
    return fact


def _warehouse_host() -> str:
    return os.getenv("POSTGRES_WAREHOUSE_HOST", "postgres-warehouse")


def _warehouse_port() -> int:
    return int(os.getenv("POSTGRES_WAREHOUSE_PORT", "5432"))


def _pg_connect():
    return psycopg2.connect(
        host=_warehouse_host(),
        port=_warehouse_port(),
        user=os.environ["POSTGRES_WAREHOUSE_USER"],
        password=os.environ["POSTGRES_WAREHOUSE_PASSWORD"],
        dbname=os.environ["POSTGRES_WAREHOUSE_DB"],
    )


def ensure_schema():
    ddl_path = Path(__file__).resolve().parents[2] / "sql" / "ddl" / "01_star_schema.sql"
    connection = _pg_connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(ddl_path.read_text(encoding="utf-8"))
    finally:
        connection.close()


def jdbc_url() -> str:
    return (
        f"jdbc:postgresql://{_warehouse_host()}:{_warehouse_port()}/"
        f"{os.environ['POSTGRES_WAREHOUSE_DB']}"
    )


def jdbc_properties() -> dict[str, str]:
    return {
        "user": os.environ["POSTGRES_WAREHOUSE_USER"],
        "password": os.environ["POSTGRES_WAREHOUSE_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def write_table(df: DataFrame, table_name: str) -> int:
    row_count = df.count()
    (
        df.write
        .mode("append")
        .jdbc(jdbc_url(), table_name, properties=jdbc_properties())
    )
    logger.info("Loaded %d rows into %s", row_count, table_name)
    return row_count


def prepare_staging_tables() -> None:
    """Recreate isolated staging tables without touching published Gold data."""
    connection = _pg_connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {STAGING_SCHEMA}")
                for table_name in GOLD_TABLES:
                    cursor.execute(
                        f"DROP TABLE IF EXISTS {STAGING_SCHEMA}.{table_name} CASCADE"
                    )
                    cursor.execute(
                        f"CREATE TABLE {STAGING_SCHEMA}.{table_name} "
                        f"(LIKE public.{table_name})"
                    )
    finally:
        connection.close()


def publish_star_tables() -> None:
    """Atomically replace all published Gold tables from staging."""
    connection = _pg_connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "TRUNCATE TABLE public.fact_order_items, "
                    "public.dim_customer, public.dim_product, "
                    "public.dim_seller, public.dim_date "
                    "RESTART IDENTITY CASCADE"
                )
                for table_name in GOLD_TABLES:
                    cursor.execute(
                        f"INSERT INTO public.{table_name} "
                        f"SELECT * FROM {STAGING_SCHEMA}.{table_name}"
                    )
    finally:
        connection.close()


def run_gold_build(silver_dir: str | None = None) -> dict[str, int]:
    silver_dir = silver_dir or os.getenv("SILVER_PATH", "data/silver")
    ensure_schema()
    spark = get_spark_session(
        app_name="Gold_StarBuild",
        master_url=os.getenv(
            "SPARK_GOLD_MASTER", os.getenv("SPARK_MASTER_URL", "local[2]")
        ),
    )
    counts: dict[str, int] = {}
    try:
        frames = {
            "dim_customer": build_dim_customer(spark, silver_dir),
            "dim_product": build_dim_product(spark, silver_dir),
            "dim_seller": build_dim_seller(spark, silver_dir),
            "dim_date": build_dim_date(spark, silver_dir),
            "fact_order_items": build_fact_order_items(spark, silver_dir),
        }
        prepare_staging_tables()
        for table_name in GOLD_TABLES:
            counts[table_name] = write_table(
                frames[table_name],
                f"{STAGING_SCHEMA}.{table_name}",
            )
        publish_star_tables()
    finally:
        stop_spark_session(spark)
    return counts


if __name__ == "__main__":
    try:
        summary = run_gold_build()
        logger.info("Gold load complete: %s", summary)
    except Exception as exc:
        logger.error("Gold load failed: %s", exc)
        sys.exit(1)
