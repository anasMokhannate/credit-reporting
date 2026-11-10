# Airflow image that can also run the pipeline jobs (PySpark + Great Expectations).
#
# The jobs live in their own virtualenv (/opt/jobs-venv) because Airflow, PySpark
# and Great Expectations pin conflicting dependencies. Airflow tasks call the jobs
# through $BERKA_JOBS_PYTHON, never by importing them into the Airflow process.
FROM apache/airflow:3.0.6-python3.12

ARG POSTGRES_JDBC_VERSION=42.7.4

USER root

# Java runtime for Spark, and the Postgres JDBC driver baked in so no job needs
# network access at run time.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java \
    && mkdir -p /opt/jars \
    && curl -fsSL -o /opt/jars/postgresql.jar \
       "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

COPY requirements.txt /tmp/requirements.txt

# PIP_USER is set to true by the base image and must be off inside a virtualenv.
RUN python3 -m venv /opt/jobs-venv \
    && PIP_USER=false /opt/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && chown -R airflow:0 /opt/jobs-venv /opt/jars

ENV JAVA_HOME=/opt/java \
    BERKA_JOBS_PYTHON=/opt/jobs-venv/bin/python \
    PYSPARK_PYTHON=/opt/jobs-venv/bin/python \
    BERKA_PROJECT_DIR=/opt/project \
    SPARK_JDBC_JAR=/opt/jars/postgresql.jar

USER airflow
