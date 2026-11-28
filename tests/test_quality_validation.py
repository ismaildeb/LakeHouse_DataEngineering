"""
Tests for the Great Expectations Silver quality gate.
"""

import pandas as pd
import pytest

from quality.validate_silver import validate_silver_table


def write_reference_table(tmp_path, table_name, column, values):
    table = tmp_path / table_name
    pd.DataFrame({column: values}).to_parquet(table)


def test_validate_silver_passes_valid_customer_table(tmp_path):
    table = tmp_path / "customers"
    pd.DataFrame(
        {
            "customer_id": ["c1", "c2"],
            "customer_unique_id": ["u1", "u2"],
        }
    ).to_parquet(table)

    assert validate_silver_table("customers", str(tmp_path)) is True


def test_validate_silver_fails_duplicate_customer_table(tmp_path):
    table = tmp_path / "customers"
    pd.DataFrame(
        {
            "customer_id": ["c1", "c1"],
            "customer_unique_id": ["u1", "u2"],
        }
    ).to_parquet(table)

    assert validate_silver_table("customers", str(tmp_path)) is False


def test_validate_silver_accepts_distinct_compound_order_item_keys(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    write_reference_table(tmp_path, "products", "product_id", ["p1"])
    write_reference_table(tmp_path, "sellers", "seller_id", ["s1"])
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_item_id": [1, 2],
            "product_id": ["p1", "p1"],
            "seller_id": ["s1", "s1"],
            "price": [1.0, 2.0],
            "freight_value": [0.5, 0.5],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is True


def test_validate_silver_fails_duplicate_compound_order_item_keys(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    write_reference_table(tmp_path, "products", "product_id", ["p1"])
    write_reference_table(tmp_path, "sellers", "seller_id", ["s1"])
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_item_id": [1, 1],
            "product_id": ["p1", "p1"],
            "seller_id": ["s1", "s1"],
            "price": [1.0, 2.0],
            "freight_value": [0.5, 0.5],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is False


def test_validate_silver_fails_out_of_range_review_score(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    table = tmp_path / "order_reviews"
    pd.DataFrame(
        {
            "review_id": ["r1"],
            "order_id": ["o1"],
            "review_score": [6],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_reviews", str(tmp_path)) is False


def test_validate_silver_fails_negative_order_item_price(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    write_reference_table(tmp_path, "products", "product_id", ["p1"])
    write_reference_table(tmp_path, "sellers", "seller_id", ["s1"])
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1"],
            "order_item_id": [1],
            "product_id": ["p1"],
            "seller_id": ["s1"],
            "price": [-0.01],
            "freight_value": [2.0],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is False


def test_validate_silver_fails_zero_payment_installments(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    table = tmp_path / "order_payments"
    pd.DataFrame(
        {
            "order_id": ["o1"],
            "payment_sequential": [1],
            "payment_type": ["credit_card"],
            "payment_installments": [0],
            "payment_value": [10.0],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_payments", str(tmp_path)) is False


def test_validate_silver_fails_delivery_before_purchase(tmp_path):
    write_reference_table(tmp_path, "customers", "customer_id", ["c1"])
    table = tmp_path / "orders"
    pd.DataFrame(
        {
            "order_id": ["o1"],
            "customer_id": ["c1"],
            "order_purchase_timestamp": pd.to_datetime(["2017-10-02"]),
            "order_delivered_customer_date": pd.to_datetime(["2017-10-01"]),
            "order_estimated_delivery_date": pd.to_datetime(["2017-10-03"]),
        }
    ).to_parquet(table)

    assert validate_silver_table("orders", str(tmp_path)) is False


def test_validate_silver_fails_orphaned_product_reference(tmp_path):
    write_reference_table(tmp_path, "orders", "order_id", ["o1"])
    write_reference_table(tmp_path, "products", "product_id", ["p1"])
    write_reference_table(tmp_path, "sellers", "seller_id", ["s1"])
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1"],
            "order_item_id": [1],
            "product_id": ["missing-product"],
            "seller_id": ["s1"],
            "price": [1.0],
            "freight_value": [0.5],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is False


def test_validate_silver_fails_missing_table(tmp_path):
    with pytest.raises(FileNotFoundError, match="Silver table not found"):
        validate_silver_table("customers", str(tmp_path))
