"""
scripts/inspect_raw.py
----------------------
Data profiling script: run this BEFORE writing any Silver transformation.
It reads each CSV with Pandas and prints:
  - Shape (rows × columns)
  - Column names and dtypes
  - Null counts per column
  - 3 sample rows

Run from the project root:
  python scripts/inspect_raw.py

No PySpark needed – pure Pandas for quick inspection.
"""

import os
from pathlib import Path

import pandas as pd

RAW_DIR = Path(os.getenv("RAW_DATA_PATH", "data/raw"))

TABLES = {
    "customers":                         "olist_customers_dataset.csv",
    "geolocation":                       "olist_geolocation_dataset.csv",
    "order_items":                       "olist_order_items_dataset.csv",
    "order_payments":                    "olist_order_payments_dataset.csv",
    "order_reviews":                     "olist_order_reviews_dataset.csv",
    "orders":                            "olist_orders_dataset.csv",
    "products":                          "olist_products_dataset.csv",
    "sellers":                           "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}

SEP = "=" * 70


def inspect(table_name: str, filepath: Path) -> None:
    if not filepath.exists():
        print(f"\n{SEP}")
        print(f"TABLE: {table_name}")
        print(f"  ⚠️  FILE NOT FOUND: {filepath}")
        print(f"  → Download from Kaggle and place in data/raw/")
        return

    df = pd.read_csv(filepath, dtype=str)   # keep everything as str, same as Bronze
    print(f"\n{SEP}")
    print(f"TABLE : {table_name}")
    print(f"FILE  : {filepath.name}")
    print(f"SHAPE : {df.shape[0]:,} rows  ×  {df.shape[1]} columns")
    print(f"\nCOLUMNS & NULL COUNTS:")
    null_counts = df.isnull().sum()
    for col in df.columns:
        pct = null_counts[col] / len(df) * 100
        print(f"  {col:<50s}  nulls: {null_counts[col]:>6,}  ({pct:.1f}%)")
    print(f"\nSAMPLE (3 rows):")
    print(df.head(3).to_string(index=False))


if __name__ == "__main__":
    print("Olist Dataset – Raw Data Inspection")
    print(f"Source directory: {RAW_DIR.resolve()}\n")
    for name, filename in TABLES.items():
        inspect(name, RAW_DIR / filename)
    print(f"\n{SEP}")
    print("Inspection complete.")
