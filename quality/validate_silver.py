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
