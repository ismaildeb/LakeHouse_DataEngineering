"""
tests/conftest.py
-----------------
Shared pytest fixtures for the whole test suite.

The key fixture here is `spark` – a SparkSession running in local mode
("local[*]") so tests never need a running Spark cluster.

Why local[*]?
  - Runs entirely in-process: no Docker, no network, no ports needed.
  - "[*]" means "use all available CPU cores".
  - Identical API to a cluster SparkSession, so tests are realistic.

Scope="session" means the SparkSession is created once and reused
across all tests in the pytest session, which is much faster than
creating/stopping one per test.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """
    Return a local SparkSession for unit tests.
    Automatically stopped after all tests finish.
    """
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("OlistPipeline_UnitTests")
        .config("spark.sql.shuffle.partitions", "2")   # speed up small test DataFrames
        .config("spark.ui.enabled", "false")           # disable web UI during tests
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", "512m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")   # silence Spark noise in test output
    yield spark
    spark.stop()
