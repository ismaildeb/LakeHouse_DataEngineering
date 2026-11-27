"""
tests/test_bronze_ingest.py
---------------------------
Unit tests for the Bronze ingestion layer (src/bronze/ingest.py).

What we test here:
  1. ingest_table() reads a CSV correctly (all columns as strings, right row count).
  2. ingest_table() raises FileNotFoundError for a missing CSV.
  3. The job is idempotent: running ingest_table() twice produces the same Parquet.
  4. The TABLES catalogue contains all 9 expected table names.

What we DON'T test here:
  - Writing to real paths (we use tmp_path from pytest so tests are self-contained).
  - The Spark cluster (we use the local fixture from conftest.py).
"""

import os

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.bronze.ingest import TABLES, ingest_table


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def sample_csv(tmp_path) -> str:
    """Write a minimal orders-like CSV to a temp file and return its path."""
    csv_content = (
        "order_id,customer_id,order_status,order_purchase_timestamp\n"
        "abc123,cust001,delivered,2017-10-02 10:56:33\n"
        "def456,cust002,shipped,2017-11-05 14:00:00\n"
    )
    csv_file = tmp_path / "sample.csv"
    csv_file.write_text(csv_content, encoding="utf-8")
    return str(csv_file)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestIngestTable:

    def test_reads_correct_row_count(self, spark: SparkSession, sample_csv, tmp_path):
        """ingest_table() should return a DataFrame with the expected number of rows."""
        df = ingest_table(spark, "test_orders", sample_csv, str(tmp_path))
        assert df.count() == 2, "Expected 2 rows from the sample CSV"

    def test_all_columns_are_strings(self, spark: SparkSession, sample_csv, tmp_path):
        """
        Bronze layer must keep every column as StringType (inferSchema=False).
        This protects against silent type coercion at ingestion time.
        """
        df = ingest_table(spark, "test_orders", sample_csv, str(tmp_path))
        for field in df.schema.fields:
            assert str(field.dataType) == "StringType()", (
                f"Column '{field.name}' should be StringType in Bronze, "
                f"got {field.dataType}"
            )

    def test_column_names_preserved(self, spark: SparkSession, sample_csv, tmp_path):
        """Column names from the CSV header must be preserved exactly."""
        df = ingest_table(spark, "test_orders", sample_csv, str(tmp_path))
        expected_cols = {"order_id", "customer_id", "order_status", "order_purchase_timestamp"}
        assert set(df.columns) == expected_cols

    def test_reads_multiline_quoted_fields(self, spark: SparkSession, tmp_path):
        csv_file = tmp_path / "multiline.csv"
        csv_file.write_text(
            'review_id,comment\n'
            'r1,"first line\nsecond line, with a ""quoted"" word"\n'
            'r2,"single-line review"\n',
            encoding="utf-8",
        )

        df = ingest_table(spark, "test_reviews", str(csv_file), str(tmp_path))

        assert df.count() == 2
        assert df.where("review_id = 'r1'").first()["comment"] == (
            'first line\nsecond line, with a "quoted" word'
        )

    def test_raises_on_missing_csv(self, spark: SparkSession, tmp_path):
        """ingest_table() must raise FileNotFoundError when the source CSV is absent."""
        with pytest.raises(FileNotFoundError, match="CSV not found"):
            ingest_table(spark, "ghost_table", "/nonexistent/path.csv", str(tmp_path))

    def test_idempotent_overwrite(self, spark: SparkSession, sample_csv, tmp_path):
        """
        Running ingest_table() twice must produce the same result (idempotence).
        No duplicates should appear in the output Parquet.
        """
        output_dir = str(tmp_path / "bronze")
        ingest_table(spark, "test_orders", sample_csv, output_dir)
        ingest_table(spark, "test_orders", sample_csv, output_dir)  # second run

        # Read back from Parquet and check row count is still 2
        result = spark.read.parquet(os.path.join(output_dir, "test_orders"))
        assert result.count() == 2, (
            "Idempotence failure: re-running ingestion should not duplicate rows"
        )

    def test_parquet_written_to_correct_path(self, spark: SparkSession, sample_csv, tmp_path):
        """The Parquet folder must be created at <output_dir>/<table_name>/."""
        output_dir = str(tmp_path / "bronze")
        ingest_table(spark, "my_table", sample_csv, output_dir)
        parquet_dir = os.path.join(output_dir, "my_table")
        assert os.path.isdir(parquet_dir), f"Expected Parquet directory at {parquet_dir}"


# ---------------------------------------------------------------------------
# Catalogue tests (no Spark needed)
# ---------------------------------------------------------------------------

class TestTableCatalogue:

    EXPECTED_TABLES = {
        "customers",
        "geolocation",
        "order_items",
        "order_payments",
        "order_reviews",
        "orders",
        "products",
        "sellers",
        "product_category_name_translation",
    }

    def test_catalogue_has_all_nine_tables(self):
        """The TABLES dict must reference all 9 Olist CSV files."""
        assert set(TABLES.keys()) == self.EXPECTED_TABLES, (
            f"Missing tables: {self.EXPECTED_TABLES - set(TABLES.keys())}"
        )

    def test_catalogue_values_are_csv_filenames(self):
        """Every value in TABLES must end with .csv."""
        for table, filename in TABLES.items():
            assert filename.endswith(".csv"), (
                f"TABLES['{table}'] = '{filename}' is not a .csv filename"
            )
