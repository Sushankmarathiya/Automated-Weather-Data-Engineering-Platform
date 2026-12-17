"""Apache Airflow DAG orchestrating the 9-stage DATAFLOW weather data pipeline."""

from __future__ import annotations

import logging
import os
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

try:  # Optional UI trigger parameter metadata (Airflow >= 2.2)
    from airflow.models.param import Param  # type: ignore[import-not-found]
except Exception:  # pragma: no cover - lightweight unit-test stub fallback
    def Param(default: Any, **_: Any) -> Any:  # type: ignore[misc]
        return default

from transformation.pipeline_tasks import (  # noqa: E402
    sanitize_run_id,
    send_failure_notification,
    task_check_api_availability,
    task_execute_dbt_models,
    task_extract_weather_data,
    task_generate_pipeline_report,
    task_load_postgresql,
    task_run_data_quality_checks,
    task_store_raw_data,
    task_transform_weather_data,
    task_validate_raw_data,
)

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict[str, Any]) -> None:
    """Airflow failure callback logging diagnostic context and sending alerts."""
    send_failure_notification(context)


def _on_dag_success(context: dict[str, Any]) -> None:
    """Airflow DAG completion callback logging run duration and outcome."""
    dag_run = context.get("dag_run")
    logger.info(
        "Airflow DAG run completed successfully | dag=%s | run_id=%s",
        getattr(dag_run, "dag_id", "weather_data_pipeline"),
        getattr(dag_run, "run_id", "unknown"),
    )


def _resolve_run_conf(context: dict[str, Any]) -> dict[str, Any]:
    """Build run configuration supporting manual params and Airflow backfill intervals."""
    dag_run = context["dag_run"]
    conf = dict(getattr(dag_run, "conf", None) or {})
    params = dict(context.get("params") or {})

    merged: dict[str, Any] = {**params, **conf}
    run_type = str(getattr(dag_run, "run_type", "") or "").lower()
    is_backfill = run_type == "backfill" or bool(merged.get("backfill"))

    if is_backfill and not conf.get("mode"):
        merged["mode"] = "archive"
        interval_start = context.get("data_interval_start") or context.get("logical_date")
        interval_end = context.get("data_interval_end")
        if interval_start is not None and not merged.get("start_date"):
            start_day = interval_start.date()
            merged["start_date"] = start_day.isoformat()
            if not merged.get("end_date"):
                if interval_end is not None and interval_end > interval_start:
                    end_day = (interval_end - timedelta(seconds=1)).date()
                    merged["end_date"] = max(start_day, end_day).isoformat()
                else:
                    merged["end_date"] = start_day.isoformat()

    if not merged.get("mode"):
        merged["mode"] = "forecast"
    return merged


def _check_api_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    conf = _resolve_run_conf(context)
    return task_check_api_availability(run_id=run_id, conf=conf)


def _extract_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    conf = _resolve_run_conf(context)
    return task_extract_weather_data(
        run_id=run_id,
        conf=conf,
        persist_immediately=False,
    )


def _store_raw_callable(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    run_id = sanitize_run_id(context["dag_run"].run_id)
    extract_meta = ti.xcom_pull(task_ids="extract_weather_data")
    if not extract_meta or "staging_file_path" not in extract_meta:
        raise ValueError("Missing 'staging_file_path' in XCom from extract_weather_data.")
    return task_store_raw_data(
        run_id=run_id,
        staging_file_path=extract_meta["staging_file_path"],
    )


def _validate_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_validate_raw_data(run_id=run_id, source_run_id=run_id)


def _transform_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_transform_weather_data(run_id=run_id, source_run_id=run_id)


def _load_postgresql_callable(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    run_id = sanitize_run_id(context["dag_run"].run_id)
    transform_meta = ti.xcom_pull(task_ids="transform_weather_data")
    if not transform_meta or "silver_file_path" not in transform_meta:
        raise ValueError("Missing 'silver_file_path' in XCom from transform_weather_data.")
    return task_load_postgresql(
        run_id=run_id,
        silver_file_path=transform_meta["silver_file_path"],
    )


def _dq_checks_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_run_data_quality_checks(run_id=run_id, run_dbt_tests=False)


def _execute_dbt_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_execute_dbt_models(run_id=run_id, run_tests=True)


def _report_callable(**context: Any) -> dict[str, Any]:
    run_id = sanitize_run_id(context["dag_run"].run_id)
    return task_generate_pipeline_report(run_id=run_id)


_ALERT_EMAILS = [
    addr.strip()
    for addr in os.getenv("AIRFLOW_ALERT_EMAILS", "").split(",")
    if addr.strip()
]

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "dataflow-engineering",
    "depends_on_past": False,
    "email": _ALERT_EMAILS,
    "email_on_failure": bool(_ALERT_EMAILS),
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="weather_data_pipeline",
    description=(
        "Automated daily Open-Meteo -> Raw Storage -> Silver -> PostgreSQL -> "
        "Data Quality -> dbt Core -> Reporting pipeline"
    ),
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    is_paused_upon_creation=False,
    on_success_callback=_on_dag_success,
    params={
        "mode": Param("forecast", type="string", enum=["forecast", "archive", "both"]),
        "cities": Param(None, type=["null", "array"]),
        "start_date": Param(None, type=["null", "string"]),
        "end_date": Param(None, type=["null", "string"]),
        "backfill": Param(False, type="boolean"),
    },
    tags=["dataflow", "weather", "etl", "dbt", "postgres", "s3"],
) as dag:
    check_api_availability_task = PythonOperator(
        task_id="check_api_availability",
        python_callable=_check_api_callable,
        execution_timeout=timedelta(minutes=5),
    )

    extract_weather_data_task = PythonOperator(
        task_id="extract_weather_data",
        python_callable=_extract_callable,
        execution_timeout=timedelta(minutes=20),
    )

    store_raw_data_task = PythonOperator(
        task_id="store_raw_data",
        python_callable=_store_raw_callable,
        execution_timeout=timedelta(minutes=15),
    )

    validate_raw_data_task = PythonOperator(
        task_id="validate_raw_data",
        python_callable=_validate_callable,
        execution_timeout=timedelta(minutes=10),
    )

    transform_weather_data_task = PythonOperator(
        task_id="transform_weather_data",
        python_callable=_transform_callable,
        execution_timeout=timedelta(minutes=20),
    )

    load_postgresql_task = PythonOperator(
        task_id="load_postgresql",
        python_callable=_load_postgresql_callable,
        execution_timeout=timedelta(minutes=20),
    )

    run_data_quality_checks_task = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=_dq_checks_callable,
        execution_timeout=timedelta(minutes=10),
    )

    execute_dbt_models_task = PythonOperator(
        task_id="execute_dbt_models",
        python_callable=_execute_dbt_callable,
        execution_timeout=timedelta(minutes=20),
    )

    generate_pipeline_report_task = PythonOperator(
        task_id="generate_pipeline_report",
        python_callable=_report_callable,
        execution_timeout=timedelta(minutes=10),
    )

    (
        check_api_availability_task
        >> extract_weather_data_task
        >> store_raw_data_task
        >> validate_raw_data_task
        >> transform_weather_data_task
        >> load_postgresql_task
        >> run_data_quality_checks_task
        >> execute_dbt_models_task
        >> generate_pipeline_report_task
    )
