# Superset with the Postgres driver, which the stock image does not ship.
FROM apache/superset:4.1.4

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.13
USER superset
