"""
src/utils/spark_session.py
--------------------------
SparkSession factory shared by all pipeline jobs (Bronze, Silver, Gold).

Design decisions:
  - Single entry point: every job calls get_spark_session() instead of
    building its own SparkSession. This prevents "multiple SparkContexts"
    errors and makes testing easier (we override the master URL).

  - master_url defaults to the SPARK_MASTER_URL env var, which is set by
    docker-compose.  In unit tests we override it to "local[*]" so no
    cluster is needed.

  - The PostgreSQL JDBC jar is added here so every job that writes to
    the Gold layer can use it without extra configuration.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.utils.logger import get_logger

logger = get_logger(__name__)

# The Spark and Airflow images use different SPARK_HOME locations.
_JDBC_JAR = str(
    Path(os.getenv("SPARK_HOME", "/opt/spark"))
    / "jars"
    / "postgresql-42.7.3.jar"
)


def get_spark_session(
    app_name: str = "OlistPipeline",
    master_url: str | None = None,
) -> SparkSession:
    """
    Create or retrieve the active SparkSession.

    Parameters
    ----------
    app_name   : str  – appears in the Spark UI; use a descriptive name per job
    master_url : str  – e.g. "spark://spark-master:7077" or "local[*]" for tests
                        Defaults to the SPARK_MASTER_URL environment variable.

    Returns
    -------
    pyspark.sql.SparkSession
    """
    if master_url is None:
        master_url = os.getenv("SPARK_MASTER_URL", "local[*]")

    logger.info("Building SparkSession | app=%s | master=%s", app_name, master_url)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master_url)
        # Add JDBC jar only if running against a real cluster or local mode
        .config("spark.jars", _JDBC_JAR if os.path.exists(_JDBC_JAR) else "")
        # Keep the configured driver memory aligned with the submit-time heap limit.
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "512m"))
        # Write Parquet using Snappy compression (good speed/size trade-off)
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Timezone: Olist data uses UTC internally
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    # Reduce Spark's own verbose logging to WARN in the console
    spark.sparkContext.setLogLevel("WARN")

    logger.info("SparkSession ready | Spark version=%s", spark.version)
    return spark


def stop_spark_session(spark: SparkSession) -> None:
    """Gracefully stop the SparkSession. Call this at the end of each job."""
    if spark:
        logger.info("Stopping SparkSession")
        spark.stop()
