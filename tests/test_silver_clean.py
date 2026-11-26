"""
Unit tests for the Silver cleaning layer.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.silver.clean import (
    category_translation_silver,
    clean_table,
    drop_duplicate_rows,
    order_items_silver,
    orders_silver,
    trim_and_null_blank,
)


def test_trim_and_convert_blank_strings(spark: SparkSession):
    df = spark.createDataFrame(
        [("  cust1  ", ""), ("cust2", "SP")],
        ["customer_id", "customer_state"],
    )

    result = trim_and_null_blank(df)

    assert result.collect()[0]["customer_id"] == "cust1"
    assert result.collect()[0]["customer_state"] is None


def test_drop_duplicates(spark: SparkSession):
    df = spark.createDataFrame(
        [("order1", 1), ("order1", 1), ("order1", 2)],
        ["order_id", "order_item_id"],
    )

    result, duplicates = drop_duplicate_rows(df, ["order_id", "order_item_id"])

    assert duplicates == 1
    assert result.count() == 2


def test_order_items_types_and_duplicate_keys(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("order1", "1", "10.5", "2.25"),
            ("order1", "1", "10.5", "2.25"),
        ],
        ["order_id", "order_item_id", "price", "freight_value"],
    )

    result, metrics = order_items_silver(df)

    assert metrics["duplicates"] == 1
    assert result.count() == 1
    assert result.schema["order_item_id"].dataType == T.IntegerType()
    assert result.schema["price"].dataType == T.DoubleType()
    assert result.schema["freight_value"].dataType == T.DoubleType()


def test_orders_timestamp_and_missing_id(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("order1", "delivered", "2017-10-02 10:56:33"),
            (None, "delivered", "2017-10-03 10:56:33"),
        ],
        ["order_id", "order_status", "order_purchase_timestamp"],
    )

    result, _ = orders_silver(df)

    assert result.count() == 1
    assert result.schema["order_purchase_timestamp"].dataType == T.TimestampType()


def test_category_translation_deduplicates(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("beleza_saude", "health_beauty"),
            ("beleza_saude", "health_beauty"),
        ],
        ["product_category_name", "product_category_name_english"],
    )

    result, metrics = category_translation_silver(df)

    assert metrics["duplicates"] == 1
    assert result.count() == 1


def test_clean_table_raises_unknown_table(spark: SparkSession, tmp_path):
    with pytest.raises(ValueError, match="Unknown Silver table"):
        clean_table(
            spark,
            "unknown",
            str(tmp_path),
            str(tmp_path),
        )
