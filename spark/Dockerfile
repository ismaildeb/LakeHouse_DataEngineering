# =============================================================================
# spark/Dockerfile  –  Custom PySpark image
#
# Base  : bitnami/spark:3.5.3
#         → Java 11 (Temurin) + Spark 3.5.3 + Python 3.11 déjà installés
#         → Évite apt-get et les problèmes réseau de build
# =============================================================================

FROM spark:3.5.8-python3

USER root

RUN curl -fsSL \
    "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
    -o /opt/spark/jars/postgresql-42.7.3.jar

COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-spark.txt

WORKDIR /opt/project
