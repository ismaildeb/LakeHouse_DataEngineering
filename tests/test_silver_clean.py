"""
Unit tests for the Silver cleaning layer.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.silver import clean as silver_clean
from src.silver.clean import (
    category_translation_silver,
    clean_table,
    customers_silver,
    drop_duplicate_rows,
    order_items_silver,
    order_payments_silver,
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


def test_drop_duplicates_is_deterministic_for_conflicting_rows(spark: SparkSession):
    rows = [
        ("order1", None, 9),
        ("order1", "b", None),
        ("order1", "a", 2),
        ("order1", "a", 1),
        ("order2", "z", 3),
    ]
    schema = ["order_id", "payload", "value"]

    for values in (rows, list(reversed(rows))):
        df = spark.createDataFrame(values, schema).repartition(3)

        result, duplicates = drop_duplicate_rows(df, ["order_id"])

        selected = {
            row["order_id"]: (row["payload"], row["value"])
            for row in result.collect()
        }
        assert duplicates == 3
        assert result.columns == schema
        assert selected == {"order1": ("a", 1), "order2": ("z", 3)}


def test_order_items_types_and_duplicate_keys(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("order1", "1", "2017-10-05 12:00:00", "10.5", "2.25"),
            ("order1", "1", "2017-10-05 12:00:00", "10.5", "2.25"),
        ],
        ["order_id", "order_item_id", "shipping_limit_date", "price", "freight_value"],
    )

    result, metrics = order_items_silver(df)

    assert metrics["duplicates"] == 1
    assert result.count() == 1
    assert result.schema["order_item_id"].dataType == T.IntegerType()
    assert result.schema["shipping_limit_date"].dataType == T.TimestampType()
    assert result.schema["price"].dataType == T.DoubleType()
    assert result.schema["freight_value"].dataType == T.DoubleType()


def test_order_payments_invalid_installments_become_null(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("o1", "1", "credit_card", "0", "10.0"),
            ("o2", "1", "credit_card", "1", "20.0"),
            ("o3", "1", "boleto", "-2", "30.0"),
            ("o4", "1", "credit_card", None, "40.0"),
        ],
        [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
    )

    result, metrics = order_payments_silver(df)
    installments = {
        row["order_id"]: row["payment_installments"]
        for row in result.collect()
    }

    assert metrics["duplicates"] == 0
    assert installments == {"o1": None, "o2": 1, "o3": None, "o4": None}
    assert result.schema["payment_installments"].dataType == T.IntegerType()


def test_customers_normalizes_city_and_state_case(spark: SparkSession):
    df = spark.createDataFrame(
        [("c1", "u1", "01001", "  Sao Paulo ", "sp")],
        ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
    )

    result, _ = customers_silver(df)
    row = result.first()

    assert row["customer_city"] == "sao paulo"
    assert row["customer_state"] == "SP"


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


def test_silver_uses_common_spark_master_when_stage_override_is_absent(monkeypatch):
    calls = []

    def get_spark_session(**kwargs):
        calls.append(kwargs)
        return object()

    monkeypatch.setenv("SPARK_MASTER_URL", "spark://test-master:7077")
    monkeypatch.delenv("SPARK_SILVER_MASTER", raising=False)
    monkeypatch.setattr(silver_clean, "get_spark_session", get_spark_session)
    monkeypatch.setattr(
        silver_clean,
        "clean_table",
        lambda *args: (1, {"duplicates": 0}),
    )
    monkeypatch.setattr(silver_clean, "stop_spark_session", lambda spark: None)

    silver_clean.run_silver_transformation("bronze", "silver")

    assert calls[0]["master_url"] == "spark://test-master:7077"


def test_clean_table_raises_unknown_table(spark: SparkSession, tmp_path):
    with pytest.raises(ValueError, match="Unknown Silver table"):
        clean_table(
            spark,
            "unknown",
            str(tmp_path),
            str(tmp_path),
        )
