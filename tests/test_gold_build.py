"""
Unit tests for Gold star-model transformations.
"""

from pyspark.sql import SparkSession

from src.gold.build_star import (
    build_dim_customer,
    build_dim_product,
    build_dim_seller,
    build_fact_order_items,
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
            ("r-tie", "o1", 1, "2017-11-02 00:00:00", "2017-11-02 12:00:00"),
            ("r-new", "o1", 5, "2017-11-02 00:00:00", "2017-11-02 12:00:00"),
            ("r-old", "o1", 1, "2017-11-01 00:00:00", "2017-11-01 12:00:00"),
        ],
        [
            "review_id",
            "order_id",
            "review_score",
            "review_creation_date",
            "review_answer_timestamp",
        ],
    ).write.mode("overwrite").parquet(str(silver / "order_reviews"))

    row = build_fact_order_items(spark, str(silver)).first()

    assert row["review_score"] == 5
