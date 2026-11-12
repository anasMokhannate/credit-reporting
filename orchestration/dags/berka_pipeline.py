"""The Berka data mart pipeline.

Each task runs one job in the jobs virtualenv ($BERKA_JOBS_PYTHON), outside the
Airflow process. All tasks of a run share one run id, which becomes the Bronze
_batch_id and the run_id of the data quality results.

A gate exits with a non-zero code when an error-level rule fails. That fails
its task, and Airflow does not run the tasks after it.

Bronze, Silver and Gold are each followed by their gate; the last task creates
the report views read by the dashboards.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

JOB_ENV = {"PYTHONPATH": "/opt/project/src", "RUN_ID": "{{ run_id }}"}


def job(task_id: str, module: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f'$BERKA_JOBS_PYTHON -m {module} --run-id "$RUN_ID"',
        env=JOB_ENV,
        append_env=True,
    )


with DAG(
    dag_id="berka_pipeline",
    description="Raw files to Bronze, Silver, Gold and report views, with data quality gates",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["berka"],
):
    bronze_load = job("bronze_load", "berka_mart.bronze.load")
    gate_0 = job("gate_0", "berka_mart.quality.gate_0")

    silver_build = job("silver_build", "berka_mart.silver.build")
    gate_1 = job("gate_1", "berka_mart.quality.gate_1")

    gold_build = job("gold_build", "berka_mart.gold.build")
    gate_2 = job("gate_2", "berka_mart.quality.gate_2")

    report_views = job("report_views", "berka_mart.marts.build")

    bronze_load >> gate_0 >> silver_build >> gate_1 >> gold_build >> gate_2 >> report_views
