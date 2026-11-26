# =============================================================================
# airflow/Dockerfile  –  Custom Airflow image
#
# Base    : apache/airflow:2.9.3-python3.10
# Extras  : pyspark, great_expectations, psycopg2
# =============================================================================

FROM apache/airflow:2.9.3-python3.10

# Copy the same Java 11 runtime used by the Spark 3.5.8 image.
COPY --from=spark:3.5.8-python3 /opt/java/openjdk /opt/java/openjdk

# Switch to root to install system utilities
USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Switch back to airflow user for pip install
USER airflow

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt

# PySpark ships spark-submit and the Spark 3.5.8 runtime.
ENV PYTHONUSERBASE=/home/airflow/.local
ENV SPARK_HOME=/home/airflow/.local/lib/python3.10/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN curl -fsSL \
    "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
    -o "${SPARK_HOME}/jars/postgresql-42.7.3.jar"
