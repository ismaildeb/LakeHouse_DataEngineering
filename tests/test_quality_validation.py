"""
Tests for the Great Expectations Silver quality gate.
"""

import pandas as pd
import pytest

from quality.validate_silver import validate_silver_table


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
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_item_id": [1, 2],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is True


def test_validate_silver_fails_duplicate_compound_order_item_keys(tmp_path):
    table = tmp_path / "order_items"
    pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_item_id": [1, 1],
        }
    ).to_parquet(table)

    assert validate_silver_table("order_items", str(tmp_path)) is False


def test_validate_silver_fails_missing_table(tmp_path):
    with pytest.raises(FileNotFoundError, match="Silver table not found"):
        validate_silver_table("customers", str(tmp_path))
