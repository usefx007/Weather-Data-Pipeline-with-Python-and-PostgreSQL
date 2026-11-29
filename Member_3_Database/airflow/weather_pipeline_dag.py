"""EXAMPLE Airflow DAG for Member 5 - NOT executed or tested by Member 3.

Uses BashOperator so the pipeline runs in the project's own virtualenv. That
avoids dependency clashes (Airflow 2.x pins SQLAlchemy 1.4; this project needs
SQLAlchemy 2.x + pandas) and gives clean exit codes:

    0 ok | 1 unexpected error | 2 data/validation error | 3 pipeline lock busy

Set in Airflow (Variables or environment):
    WEATHER_PROJECT_DIR   absolute path of the Member_3_Database folder
    WEATHER_PYTHON        python executable of the project's venv
    WEATHER_STAGING_CSV   path of the staging CSV produced upstream
and provide DB_* settings (DB_AUTH=sql, DB_USER, DB_PASSWORD, ...) via
environment/secret backend - NOT in the DAG file.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "{{ var.value.WEATHER_PROJECT_DIR }}"
PYTHON = "{{ var.value.get('WEATHER_PYTHON', 'python') }}"


def stage_cmd(args: str) -> str:
    return f'cd "{PROJECT}" && "{PYTHON}" -m src.run_pipeline {args}'


default_args = {
    "owner": "member-3",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_data_pipeline_db",
    description="Staging -> clean -> daily summary (database stages only)",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    load_staging = BashOperator(
        task_id="load_staging",
        bash_command=stage_cmd('--stage load-staging --csv "{{ var.value.WEATHER_STAGING_CSV }}"'),
    )
    validate_staging = BashOperator(task_id="validate_staging", bash_command=stage_cmd("--stage validate-staging"))
    incremental_load = BashOperator(task_id="incremental_load", bash_command=stage_cmd("--stage incremental-load"))
    validate_clean = BashOperator(task_id="validate_clean", bash_command=stage_cmd("--stage validate-clean"))
    daily_summary = BashOperator(task_id="daily_summary", bash_command=stage_cmd("--stage daily-summary"))
    validate_final = BashOperator(task_id="validate_final", bash_command=stage_cmd("--stage validate"))

    (load_staging >> validate_staging >> incremental_load
     >> validate_clean >> daily_summary >> validate_final)
