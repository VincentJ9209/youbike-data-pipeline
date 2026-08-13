"""Local YouBike ELT orchestration: ingestion, dbt run, then dbt test."""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://youbike:change-me@postgres:5432/youbike")
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")


def execute_ingestion(database_url: str) -> dict[str, int]:
    """Defer application imports until the task process executes."""
    from youbike_pipeline.pipeline import run_ingestion

    return run_ingestion(database_url)

with DAG(
    dag_id="youbike_pipeline",
    description="Load YouBike snapshots and build local dbt models.",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["youbike", "portfolio"],
) as dag:
    extract_and_load = PythonOperator(
        task_id="extract_and_load",
        python_callable=execute_ingestion,
        op_kwargs={"database_url": DATABASE_URL},
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir {DBT_PROJECT_DIR}",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir {DBT_PROJECT_DIR}",
    )

    extract_and_load >> dbt_run >> dbt_test
