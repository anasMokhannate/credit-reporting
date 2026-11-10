#!/bin/bash
# Runs once, when the Postgres data volume is first created.
# One server, three databases: the warehouse (medallion schemas) plus the
# metadata databases of Airflow and Superset, each with its own role.
set -euo pipefail

create_role_and_db() {
  local role="$1" password="$2" db="$3"
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
       -v role="$role" -v password="$password" -v db="$db" <<'SQL'
CREATE ROLE :"role" LOGIN PASSWORD :'password';
CREATE DATABASE :"db" OWNER :"role";
SQL
}

create_role_and_db "$WAREHOUSE_USER"   "$WAREHOUSE_PASSWORD"   "$WAREHOUSE_DB"
create_role_and_db "$AIRFLOW_DB_USER"  "$AIRFLOW_DB_PASSWORD"  "$AIRFLOW_DB_NAME"
create_role_and_db "$SUPERSET_DB_USER" "$SUPERSET_DB_PASSWORD" "$SUPERSET_DB_NAME"

# Warehouse schemas:
#   ref     reference data (code mappings, district columns, amount bands)
#   bronze  raw files as text, per batch, with audit columns
#   silver  typed, decoded, deduplicated tables and *_rejected tables
#   gold    star schema and the derived loan snapshot
#   reports KPI marts read by Superset
#   dq      dq_results and other data quality outputs
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$WAREHOUSE_DB" -v role="$WAREHOUSE_USER" <<'SQL'
CREATE SCHEMA ref     AUTHORIZATION :"role";
CREATE SCHEMA bronze  AUTHORIZATION :"role";
CREATE SCHEMA silver  AUTHORIZATION :"role";
CREATE SCHEMA gold    AUTHORIZATION :"role";
CREATE SCHEMA reports AUTHORIZATION :"role";
CREATE SCHEMA dq      AUTHORIZATION :"role";
SQL
