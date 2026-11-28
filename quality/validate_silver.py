"""
Great Expectations validation for the Olist Silver zone.

This module uses the Great Expectations Core API to validate pandas DataFrames.
It fails the pipeline when a required key is null or duplicated.
"""

import os
import sys
from pathlib import Path

import great_expectations as gx
import pandas as pd

from src.utils.logger import get_logger

logger = get_logger(__name__)

PRIMARY_KEYS = {
    "customers": ["customer_id"],
    "geolocation": [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
    "orders": ["order_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "product_category_name_translation": ["product_category_name"],
}

REQUIRED_COLUMNS = {
    "orders": ["customer_id"],
    "order_items": [
        "product_id",
        "seller_id",
        "price",
        "freight_value",
    ],
    "order_payments": ["payment_value"],
    "order_reviews": ["review_score"],
}

REFERENTIAL_KEYS = {
    "orders": (("customer_id", "customers", "customer_id"),),
    "order_items": (
        ("order_id", "orders", "order_id"),
        ("product_id", "products", "product_id"),
        ("seller_id", "sellers", "seller_id"),
    ),
    "order_payments": (("order_id", "orders", "order_id"),),
    "order_reviews": (("order_id", "orders", "order_id"),),
}

COLUMN_RANGES = {
    "geolocation": {
        "geolocation_lat": (-90, 90),
        "geolocation_lng": (-180, 180),
    },
    "order_items": {
        "order_item_id": (1, None),
        "price": (0, None),
        "freight_value": (0, None),
    },
    "order_payments": {
        "payment_sequential": (1, None),
        "payment_installments": (1, None),
        "payment_value": (0, None),
    },
    "order_reviews": {
        "review_score": (1, 5),
    },
    "products": {
        "product_name_lenght": (0, None),
        "product_description_lenght": (0, None),
        "product_photos_qty": (0, None),
        "product_weight_g": (0, None),
        "product_length_cm": (0, None),
        "product_height_cm": (0, None),
        "product_width_cm": (0, None),
    },
}

DATE_ORDER_RULES = {
    "orders": (
        ("order_delivered_customer_date", "order_purchase_timestamp"),
        ("order_estimated_delivery_date", "order_purchase_timestamp"),
    ),
}


def validate_silver_table(
    table_name: str,
    silver_dir: str,
) -> bool:
    """Validate one Silver table and return True only if every check passes."""
    table_path = Path(silver_dir) / table_name
    if not table_path.exists():
        raise FileNotFoundError(f"Silver table not found: {table_path}")

    dataframe = pd.read_parquet(table_path)
    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas(name=f"{table_name}_source")
    data_asset = data_source.add_dataframe_asset(name=table_name)
    batch_definition = data_asset.add_batch_definition_whole_dataframe(
        name=f"{table_name}_batch"
    )
    suite = context.suites.add(
        gx.ExpectationSuite(name=f"{table_name}_expectations")
    )

    success = True

    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1)
    )

    for column in REQUIRED_COLUMNS.get(table_name, []):
        if column not in dataframe.columns:
            logger.error("Table '%s': missing required column '%s'", table_name, column)
            success = False
            continue

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=column)
        )

    for column, (minimum, maximum) in COLUMN_RANGES.get(table_name, {}).items():
        if column not in dataframe.columns:
            logger.error("Table '%s': missing quality column '%s'", table_name, column)
            success = False
            continue

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=minimum,
                max_value=maximum,
            )
        )

    for later_column, earlier_column in DATE_ORDER_RULES.get(table_name, ()):
        missing_columns = [
            column
            for column in (later_column, earlier_column)
            if column not in dataframe.columns
        ]
        if missing_columns:
            logger.error(
                "Table '%s': missing date quality columns %s",
                table_name,
                missing_columns,
            )
            success = False
            continue

        suite.add_expectation(
            gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                column_A=later_column,
                column_B=earlier_column,
                or_equal=True,
                ignore_row_if="either_value_is_missing",
            )
        )

    for column, reference_table, reference_column in REFERENTIAL_KEYS.get(
        table_name, ()
    ):
        if column not in dataframe.columns:
            logger.error(
                "Table '%s': missing foreign-key column '%s'",
                table_name,
                column,
            )
            success = False
            continue

        reference_path = Path(silver_dir) / reference_table
        if not reference_path.exists():
            raise FileNotFoundError(
                f"Reference Silver table not found: {reference_path}"
            )

        reference_values = set(
            pd.read_parquet(reference_path, columns=[reference_column])[reference_column]
            .dropna()
            .tolist()
        )
        fk_check_col = f"_fk_valid_{column}"
        dataframe[fk_check_col] = dataframe[column].isna() | dataframe[column].isin(
            reference_values
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column=fk_check_col,
                value_set=[True],
            )
        )

    key_columns = PRIMARY_KEYS.get(table_name, [])
    for column in key_columns:
        if column not in dataframe.columns:
            logger.error("Table '%s': missing key column '%s'", table_name, column)
            success = False
            continue

        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=column)
        )

    if key_columns and all(column in dataframe.columns for column in key_columns):
        if len(key_columns) == 1:
            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeUnique(
                    column=key_columns[0]
                )
            )
        else:
            suite.add_expectation(
                gx.expectations.ExpectCompoundColumnsToBeUnique(
                    column_list=key_columns
                )
            )

    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(
            name=f"{table_name}_validation",
            data=batch_definition,
            suite=suite,
        )
    )
    validation = validation_definition.run(
        batch_parameters={"dataframe": dataframe}
    )

    if not validation.success:
        success = False
        for result in validation.results:
            if not result.success:
                logger.error(
                    "Great Expectations failed table='%s' expectation=%s",
                    table_name,
                    result.expectation_config.type,
                )

    if success:
        logger.info(
            "Great Expectations passed table='%s' rows=%d",
            table_name,
            len(dataframe),
        )
    return success


def run_silver_validation(
    silver_dir: str | None = None,
) -> dict[str, bool]:
    silver_dir = silver_dir or os.getenv("SILVER_PATH", "data/silver")
    results: dict[str, bool] = {}

    for table_name in PRIMARY_KEYS:
        try:
            results[table_name] = validate_silver_table(table_name, silver_dir)
        except (
            FileNotFoundError,
            ImportError,
            KeyError,
            OSError,
            ValueError,
        ) as exc:
            logger.error("Silver validation failed table='%s': %s", table_name, exc)
            results[table_name] = False

    if not all(results.values()):
        raise RuntimeError("One or more Great Expectations Silver validations failed")
    return results


if __name__ == "__main__":
    try:
        run_silver_validation()
    except Exception as exc:
        logger.error("Quality gate failed: %s", exc)
        sys.exit(1)
