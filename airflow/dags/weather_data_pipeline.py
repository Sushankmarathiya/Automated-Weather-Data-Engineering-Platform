"""Apache Airflow DAG orchestrating the DATAFLOW end-to-end weather pipeline."""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# Ensure project root is importable inside Airflow workers and local test runners
for _candidate_root in (Path("/opt/airflow/project"), Path(__file__).resolve().parents[2]):
    if _candidate_root.is_dir() and str(_candidate_root) not in sys.path:
        sys.path.insert(0, str(_candidate_root))

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402

from transformation.pipeline_tasks import (  # noqa: E402
    sanitize_run_id,
    task_extract_weather_data,
    task_generate_pipeline_report,
    task_load_to_postgres,
    task_run_data_quality_checks,
    task_run_dbt_models,
    task_transform_weather_data,
    task_validate_raw_data,
)

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict[str, Any]) -> None:
    """Airflow failure callback logging diagnostic context."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "Airflow task failure | dag=%s | task=%s | run_id=%s | exception=%s",
        getattr(ti, "dag_id", "weather_data_pipeline"),
        getattr(ti, "task_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        exc,
    )


def _extract_callable(**context: Any) -> dict[str, Any]:
    dag_run = context["dag_run"]
    run_id = sanitize_run_id(dag_run.run_id)
    conf = dict(getattr(dag_run, "conf", None) or {})
    return task_extract_weather_data(run_id=run_id, conf=conf)


def _validate_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_validate_raw_data(run_id=run_id)


def _transform_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_transform_weather_data(run_id=run_id)


def _load_callable(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    run_id = sanitize_run_id(context["dag_run"].run_id)
    transform_meta = ti.xcom_pull(task_ids="transform_weather_data")
    if not transform_meta or "silver_file_path" not in transform_meta:
        raise ValueError("Missing 'silver_file_path' in XCom from transform_weather_data.")
    return task_load_to_postgres(
        run_id=run_id,
        silver_file_path=transform_meta["silver_file_path"],
    )


def _dbt_run_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_run_dbt_models(run_id=run_id)


def _dq_checks_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_run_data_quality_checks(run_id=run_id)


def _report_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_generate_pipeline_report(run_id=run_id)


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "dataflow-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="weather_data_pipeline",
    description="Automated daily Open-Meteo Bronze -> Silver -> PostgreSQL -> dbt -> DQ pipeline",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["dataflow", "weather", "etl", "dbt", "postgres"],
) as dag:
    extract_weather_data_task = PythonOperator(
        task_id="extract_weather_data",
        python_callable=_extract_callable,
    )

    validate_raw_data_task = PythonOperator(
        task_id="validate_raw_data",
        python_callable=_validate_callable,
    )

    transform_weather_data_task = PythonOperator(
        task_id="transform_weather_data",
        python_callable=_transform_callable,
    )

    load_to_postgres_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=_load_callable,
    )

    run_dbt_models_task = PythonOperator(
        task_id="run_dbt_models",
        python_callable=_dbt_run_callable,
    )

    run_data_quality_checks_task = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=_dq_checks_callable,
    )

    generate_pipeline_report_task = PythonOperator(
        task_id="generate_pipeline_report",
        python_callable=_report_callable,
    )

    (
        extract_weather_data_task
        >> validate_raw_data_task
        >> transform_weather_data_task
        >> load_to_postgres_task
        >> run_dbt_models_task
        >> run_data_quality_checks_task
        >> generate_pipeline_report_task
    )
