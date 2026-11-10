"""Infrastructure check: Airflow runs a Spark job that writes to the warehouse.

Jobs run in their own virtualenv ($BERKA_JOBS_PYTHON), outside the Airflow
process, with the project source on PYTHONPATH.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

JOB_ENV = {"PYTHONPATH": "/opt/project/src"}

with DAG(
    dag_id="smoke_test",
    description="Spark to Postgres round trip, run from Airflow",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["infra"],
):
    BashOperator(
        task_id="spark_to_postgres",
        bash_command="$BERKA_JOBS_PYTHON -m berka_mart.smoke",
        env=JOB_ENV,
        append_env=True,
    )
