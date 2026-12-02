import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger("airflow.task")

PROJECT_ROOT = "/opt/project"
PYTHON_BIN = "/opt/project_venv/bin/python"

M1_DIR = f"{PROJECT_ROOT}/Member 1 — Data Extraction"
M2_DIR = f"{PROJECT_ROOT}/Member 2 — Data Cleaning & Transformation"
M3_DIR = f"{PROJECT_ROOT}/Member_3_Database"
STAGING_CSV = f"{M2_DIR}/output/weather_staging.csv"


def log_task_success(context):
    ti = context["task_instance"]
    logger.info(f"[SUCCESS] Task '{ti.task_id}' completed successfully for run {context['run_id']}.")


def log_task_failure(context):
    ti = context["task_instance"]
    logger.error(f"[FAILED] Task '{ti.task_id}' failed on try {ti.try_number}. Check logs for details.")


def log_task_retry(context):
    ti = context["task_instance"]
    logger.warning(f"[RETRY] Retrying task '{ti.task_id}' (attempt {ti.try_number}).")


def db_stage_cmd(stage_args: str) -> str:
    return f'cd "{M3_DIR}" && "{PYTHON_BIN}" -m src.run_pipeline {stage_args}'


default_args = {
    "owner": "member-5-orchestration",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "on_success_callback": log_task_success,
    "on_failure_callback": log_task_failure,
    "on_retry_callback": log_task_retry,
}

with DAG(
    dag_id="weather_pipeline_dag",
    description="End-to-End Weather Data Pipeline: Extract -> Transform -> Load",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["weather", "etl", "orchestration"],
) as dag:

    # 1. Extract (Member 1)
    extract_task = BashOperator(
        task_id="extract_weather_data",
        bash_command=f'cd "{M1_DIR}" && "{PYTHON_BIN}" extract_weather.py',
    )

    # 2. Transform & Clean (Member 2)
    transform_task = BashOperator(
        task_id="transform_and_clean_data",
        bash_command=f'cd "{M2_DIR}" && "{PYTHON_BIN}" pipeline.py',
    )

    # 3. Load & Validate in Database (Member 3)
    load_staging_task = BashOperator(
        task_id="load_staging",
        bash_command=db_stage_cmd(f'--stage load-staging --csv "{STAGING_CSV}"'),
        do_xcom_push=True,
    )

    validate_staging_task = BashOperator(
        task_id="validate_staging",
        bash_command=db_stage_cmd("--stage validate-staging"),
    )

    incremental_load_task = BashOperator(
        task_id="incremental_load",
        bash_command=db_stage_cmd("--stage incremental-load"),
    )

    validate_clean_task = BashOperator(
        task_id="validate_clean",
        bash_command=db_stage_cmd("--stage validate-clean"),
    )

    daily_summary_task = BashOperator(
        task_id="daily_summary",
        bash_command=db_stage_cmd("--stage daily-summary"),
    )

    validate_final_task = BashOperator(
        task_id="validate_final",
        bash_command=db_stage_cmd("--stage validate"),
    )

    # Pipeline Execution Order: Extract -> Transform -> Load
    (
        extract_task
        >> transform_task
        >> load_staging_task
        >> validate_staging_task
        >> incremental_load_task
        >> validate_clean_task
        >> daily_summary_task
        >> validate_final_task
    )