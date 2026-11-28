# =============================================================================
# spark/Dockerfile  –  Custom PySpark image
#
# Base  : spark:3.5.8-python3 (official Apache Spark image)
#         -> Java + Spark 3.5.8 + Python 3 already installed in /opt/spark
# =============================================================================

FROM spark:3.5.8-python3

USER root

RUN curl -fsSL \
    "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
    -o /opt/spark/jars/postgresql-42.7.3.jar

COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-spark.txt

WORKDIR /opt/project
