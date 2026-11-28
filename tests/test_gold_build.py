"""
Unit tests for Gold star-model transformations.
"""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from src.gold import build_star
from src.gold.build_star import (
    GOLD_TABLES,
    build_dim_customer,
    build_dim_product,
    build_dim_seller,
    build_fact_order_items,
    jdbc_url,
)


def test_dim_customer_key_and_fields(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    table = silver / "customers"
    table.mkdir(parents=True)
    spark.createDataFrame(
        [
            ("c1", "u1", "10000", "Tetouan", "MA"),
            ("c2", "u2", "20000", "Casablanca", "MA"),
        ],
        [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
    ).write.mode("overwrite").parquet(str(table))

    result = build_dim_customer(spark, str(silver))

    assert result.count() == 2
    assert set(result.columns) == {
        "customer_key",
        "customer_unique_id",
        "zip_code_prefix",
        "city",
        "state",
    }


def test_dim_seller_key_and_fields(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    table = silver / "sellers"
    table.mkdir(parents=True)
    spark.createDataFrame(
        [("s1", "30000", "Sao Paulo", "SP")],
        ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    ).write.mode("overwrite").parquet(str(table))

    result = build_dim_seller(spark, str(silver))

    assert result.count() == 1
    assert result.first()["seller_key"] == "s1"


def test_dim_product_translation(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    for name in ("products", "product_category_name_translation"):
        (silver / name).mkdir(parents=True)
    spark.createDataFrame(
        [("p1", "beleza_saude", 10, 20, 2, 100.0, 10.0, 5.0, 8.0)],
        [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
    ).write.mode("overwrite").parquet(str(silver / "products"))
    spark.createDataFrame(
        [("beleza_saude", "health_beauty")],
        ["product_category_name", "product_category_name_english"],
    ).write.mode("overwrite").parquet(
        str(silver / "product_category_name_translation")
    )

    result = build_dim_product(spark, str(silver))

    assert result.first()["category_name_english"] == "health_beauty"


def test_fact_late_delivery_and_keys(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    for name in ("orders", "order_items", "order_reviews"):
        (silver / name).mkdir(parents=True)
    spark.createDataFrame(
        [("o1", "c1", "delivered", "2017-10-01 10:00:00",
          "2017-10-12 10:00:00", "2017-10-10 10:00:00")],
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    ).write.mode("overwrite").parquet(str(silver / "orders"))
    spark.createDataFrame(
        [("o1", 1, "p1", "s1", 10.0, 2.0)],
        ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    ).write.mode("overwrite").parquet(str(silver / "order_items"))
    spark.createDataFrame(
        [("r1", "o1", 2)],
        ["review_id", "order_id", "review_score"],
    ).write.mode("overwrite").parquet(str(silver / "order_reviews"))

    result = build_fact_order_items(spark, str(silver))

    row = result.first()
    assert row["customer_key"] == "c1"
    assert row["is_late"] is True
    assert row["review_score"] == 2


def test_fact_uses_latest_review_for_order(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    for name in ("orders", "order_items", "order_reviews"):
        (silver / name).mkdir(parents=True)
    spark.createDataFrame(
        [("o1", "c1", "delivered", "2017-10-01 10:00:00",
          "2017-10-12 10:00:00", "2017-10-10 10:00:00")],
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    ).write.mode("overwrite").parquet(str(silver / "orders"))
    spark.createDataFrame(
        [("o1", 1, "p1", "s1", 10.0, 2.0)],
        ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    ).write.mode("overwrite").parquet(str(silver / "order_items"))
    spark.createDataFrame(
        [
            (
                "r-tie", "o1", 1, "Tie title", "Tie message",
                "2017-11-02 00:00:00", "2017-11-02 12:00:00",
            ),
            (
                "r-new", "o1", 5, "New title", "New message",
                "2017-11-02 00:00:00", "2017-11-02 12:00:00",
            ),
            (
                "r-old", "o1", 1, "Old title", "Old message",
                "2017-11-01 00:00:00", "2017-11-01 12:00:00",
            ),
        ],
        [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
    ).write.mode("overwrite").parquet(str(silver / "order_reviews"))

    row = build_fact_order_items(spark, str(silver)).first()

    assert row["review_score"] == 5


def test_fact_is_late_is_null_when_undelivered(spark: SparkSession, tmp_path):
    silver = tmp_path / "silver"
    for name in ("orders", "order_items", "order_reviews"):
        (silver / name).mkdir(parents=True)
    spark.createDataFrame(
        [(
            "o1",
            "c1",
            "shipped",
            datetime(2017, 10, 1, 10, 0, 0),
            None,
            datetime(2017, 10, 10, 10, 0, 0),
        )],
        schema=(
            "order_id STRING, customer_id STRING, order_status STRING, "
            "order_purchase_timestamp TIMESTAMP, "
            "order_delivered_customer_date TIMESTAMP, "
            "order_estimated_delivery_date TIMESTAMP"
        ),
    ).write.mode("overwrite").parquet(str(silver / "orders"))
    spark.createDataFrame(
        [("o1", 1, "p1", "s1", 10.0, 2.0)],
        ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    ).write.mode("overwrite").parquet(str(silver / "order_items"))
    spark.createDataFrame(
        [("r1", "o1", 4)],
        ["review_id", "order_id", "review_score"],
    ).write.mode("overwrite").parquet(str(silver / "order_reviews"))

    row = build_fact_order_items(spark, str(silver)).first()

    assert row["delivered_date_key"] is None
    assert row["is_late"] is None


def test_jdbc_url_uses_warehouse_host_port_and_database(monkeypatch):
    monkeypatch.setenv("POSTGRES_WAREHOUSE_HOST", "warehouse.example")
    monkeypatch.setenv("POSTGRES_WAREHOUSE_PORT", "6543")
    monkeypatch.setenv("POSTGRES_WAREHOUSE_DB", "olist_test")

    assert jdbc_url() == "jdbc:postgresql://warehouse.example:6543/olist_test"


def test_run_gold_build_loads_staging_before_publication(monkeypatch):
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://test-master:7077")
    events = []
    frames = {table: object() for table in GOLD_TABLES}
    spark = object()

    monkeypatch.setattr(build_star, "ensure_schema", lambda: events.append("schema"))
    monkeypatch.setattr(
        build_star,
        "get_spark_session",
        lambda **kwargs: events.append(("spark", kwargs["master_url"])) or spark,
    )
    for table in GOLD_TABLES:
        monkeypatch.setattr(
            build_star,
            f"build_{table}",
            lambda spark, silver_dir, table=table: frames[table],
        )
    monkeypatch.setattr(
        build_star,
        "prepare_staging_tables",
        lambda: events.append("prepare"),
    )

    def write_table(frame, table):
        events.append(("write", table))
        return 1

    monkeypatch.setattr(build_star, "write_table", write_table)
    monkeypatch.setattr(
        build_star, "publish_star_tables",
        lambda: events.append("publish"),
    )
    monkeypatch.setattr(
        build_star, "stop_spark_session",
        lambda spark: events.append("stop"),
    )

    counts = build_star.run_gold_build("silver")

    assert events == [
        "schema",
        ("spark", "spark://test-master:7077"),
        "prepare",
        *[("write", f"olist_staging.{table}") for table in GOLD_TABLES],
        "publish",
        "stop",
    ]
    assert counts == {table: 1 for table in GOLD_TABLES}


def test_run_gold_build_does_not_publish_after_staging_failure(monkeypatch):
    published = False
    stopped = False
    frames = {table: object() for table in GOLD_TABLES}

    monkeypatch.setattr(build_star, "ensure_schema", lambda: None)
    monkeypatch.setattr(build_star, "get_spark_session", lambda **kwargs: object())
    for table in GOLD_TABLES:
        monkeypatch.setattr(
            build_star,
            f"build_{table}",
            lambda spark, silver_dir, table=table: frames[table],
        )
    monkeypatch.setattr(build_star, "prepare_staging_tables", lambda: None)

    def fail_write(frame, table):
        raise RuntimeError("staging write failed")

    def publish():
        nonlocal published
        published = True

    def stop(spark):
        nonlocal stopped
        stopped = True

    monkeypatch.setattr(build_star, "write_table", fail_write)
    monkeypatch.setattr(build_star, "publish_star_tables", publish)
    monkeypatch.setattr(build_star, "stop_spark_session", stop)

    with pytest.raises(RuntimeError, match="staging write failed"):
        build_star.run_gold_build("silver")

    assert published is False
    assert stopped is True
