"""Unit and end-to-end integration tests for the 9-task Airflow DAG and handlers."""

from __future__ import annotations

import importlib.util
import json
import sys
import types
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text

from database.connection import (
    check_connection,
    get_connection,
    get_engine,
    initialize_schema,
    reset_engine,
)
from ingestion.api_client import CITIES_BY_NAME, OpenMeteoClient, RawExtractionPayload
from ingestion.exceptions import OpenMeteoRetryableError, OpenMeteoTimeoutError
from ingestion.extract import ExtractionError
from transformation.pipeline_tasks import (
    resolve_dbt_executable,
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


def _install_airflow_stub_if_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide a lightweight Airflow stub when Apache Airflow is not installed locally."""
    try:
        import airflow  # noqa: F401

        if hasattr(airflow, "DAG"):
            return
    except ImportError:
        pass

    airflow_mod = types.ModuleType("airflow")
    models_mod = types.ModuleType("airflow.models")
    param_mod = types.ModuleType("airflow.models.param")
    operators_mod = types.ModuleType("airflow.operators")
    python_mod = types.ModuleType("airflow.operators.python")

    class _FakeDAG:
        active_dag = None

        def __init__(self, dag_id, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks = {}

        def __enter__(self):
            _FakeDAG.active_dag = self
            return self

        def __exit__(self, *args):
            _FakeDAG.active_dag = None

    class _FakePythonOperator:
        def __init__(self, task_id, python_callable, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.kwargs = kwargs
            self.execution_timeout = kwargs.get("execution_timeout")
            self.downstream_task_ids = set()
            self.upstream_task_ids = set()
            if _FakeDAG.active_dag is not None:
                _FakeDAG.active_dag.tasks[task_id] = self

        def __rshift__(self, other):
            self.downstream_task_ids.add(other.task_id)
            other.upstream_task_ids.add(self.task_id)
            return other

    def _fake_param(default=None, **kwargs):
        return default

    airflow_mod.DAG = _FakeDAG
    param_mod.Param = _fake_param
    python_mod.PythonOperator = _FakePythonOperator

    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.models", models_mod)
    monkeypatch.setitem(sys.modules, "airflow.models.param", param_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators", operators_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", python_mod)


def _load_dag_module(monkeypatch: pytest.MonkeyPatch):
    _install_airflow_stub_if_missing(monkeypatch)
    dag_path = (
        Path(__file__).resolve().parent.parent / "airflow" / "dags" / "weather_data_pipeline.py"
    )
    spec = importlib.util.spec_from_file_location("weather_data_pipeline_dag", dag_path)
    assert spec is not None and spec.loader is not None
    dag_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dag_module)
    return dag_module


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_sanitize_run_id_truncates_and_cleans() -> None:
    raw = "manual__2026-12-08T00:00:00+00:00_" + ("x" * 60)
    sanitized = sanitize_run_id(raw)
    assert len(sanitized) == 64
    assert "+" not in sanitized
    assert ":" not in sanitized


def test_resolve_dbt_executable_returns_existing_binary() -> None:
    dbt_path = resolve_dbt_executable()
    assert "dbt" in Path(dbt_path).name.lower()


def test_airflow_dag_nine_tasks_timeouts_and_dependencies(monkeypatch: pytest.MonkeyPatch) -> None:
    dag_module = _load_dag_module(monkeypatch)
    dag = dag_module.dag

    assert dag.dag_id == "weather_data_pipeline"

    expected_order = [
        "check_api_availability",
        "extract_weather_data",
        "store_raw_data",
        "validate_raw_data",
        "transform_weather_data",
        "load_postgresql",
        "run_data_quality_checks",
        "execute_dbt_models",
        "generate_pipeline_report",
    ]
    assert list(dag.tasks.keys()) == expected_order

    for upstream, downstream in zip(expected_order, expected_order[1:]):
        assert downstream in dag.tasks[upstream].downstream_task_ids
        assert upstream in dag.tasks[downstream].upstream_task_ids
        assert dag.tasks[upstream].execution_timeout is not None
    assert dag.tasks[expected_order[-1]].execution_timeout is not None

    if hasattr(dag, "kwargs"):
        assert dag.kwargs["schedule"] == "@daily"
        assert dag.kwargs["catchup"] is False
        assert dag.kwargs["max_active_runs"] == 1
        assert dag.kwargs["dagrun_timeout"] == timedelta(minutes=90)
        assert dag.kwargs["default_args"]["retries"] == 3
        assert dag.kwargs["default_args"]["retry_exponential_backoff"] is True
        assert callable(dag.kwargs["default_args"]["on_failure_callback"])
    else:
        assert dag.schedule == "@daily"
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        assert dag.default_args["retries"] == 3


def test_backfill_conf_resolves_archive_dates(monkeypatch: pytest.MonkeyPatch) -> None:
    dag_module = _load_dag_module(monkeypatch)

    fake_run = types.SimpleNamespace(run_id="backfill__2026-12-01", run_type="backfill", conf={})
    ctx = {
        "dag_run": fake_run,
        "params": {"mode": "forecast"},
        "data_interval_start": datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        "data_interval_end": datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc),
    }
    resolved = dag_module._resolve_run_conf(ctx)
    assert resolved["mode"] == "archive"
    assert resolved["start_date"] == "2026-12-01"
    assert resolved["end_date"] == "2026-12-01"


def test_decoupled_extract_avoids_repeated_api_calls_on_retry(tmp_path: Path) -> None:
    mock_client = MagicMock(spec=OpenMeteoClient)
    delhi = CITIES_BY_NAME["delhi"]
    mock_client.fetch_forecast.return_value = RawExtractionPayload(
        city=delhi,
        endpoint_type="forecast",
        request_url="https://api.open-meteo.com/v1/forecast?test=reuse",
        payload={
            "latitude": delhi.latitude,
            "longitude": delhi.longitude,
            "hourly": {
                "time": ["2026-12-15T00:00"],
                "temperature_2m": [15.5],
                "relative_humidity_2m": [70],
                "precipitation": [0.0],
                "rain": [0.0],
                "wind_speed_10m": [5.0],
                "wind_direction_10m": [270],
                "surface_pressure": [990.0],
                "pressure_msl": [1015.0],
                "weather_code": [0],
            },
        },
        extracted_at=datetime(2026, 12, 15, 6, 0, tzinfo=timezone.utc),
    )

    mock_engine = MagicMock()
    first = task_extract_weather_data(
        run_id="retry_staging_run",
        conf={"mode": "forecast", "cities": ["Delhi"]},
        bronze_dir=tmp_path,
        client=mock_client,
        engine=mock_engine,
        persist_immediately=False,
    )
    second = task_extract_weather_data(
        run_id="retry_staging_run",
        conf={"mode": "forecast", "cities": ["Delhi"]},
        bronze_dir=tmp_path,
        client=mock_client,
        engine=mock_engine,
        persist_immediately=False,
    )

    assert first["reused_staging"] is False
    assert second["reused_staging"] is True
    # API was invoked only ONCE even across retries!
    assert mock_client.fetch_forecast.call_count == 1


def test_failure_notification_posts_webhook(monkeypatch: pytest.MonkeyPatch) -> None:
    posted: list[dict] = []

    def _fake_post(url: str, json: dict, timeout: int):
        posted.append({"url": url, "json": json, "timeout": timeout})
        return MagicMock(status_code=200)

    monkeypatch.setenv("AIRFLOW_FAILURE_WEBHOOK_URL", "https://hooks.example.test/services/123")
    monkeypatch.setattr("transformation.pipeline_tasks.requests.post", _fake_post)

    ctx = {
        "task_instance": types.SimpleNamespace(
            dag_id="weather_data_pipeline",
            task_id="extract_weather_data",
            try_number=3,
            log_url="http://localhost:8080/log",
        ),
        "dag_run": types.SimpleNamespace(run_id="manual__123"),
        "exception": RuntimeError("Open-Meteo timeout"),
    }
    send_failure_notification(ctx)
    assert len(posted) == 1
    assert posted[0]["json"]["task_id"] == "extract_weather_data"
    assert posted[0]["json"]["run_id"] == "manual__123"


# ==============================================================================
# END-TO-END INTEGRATION TEST (9 Pipeline Tasks against Live Services)
# ==============================================================================


@pytest.mark.api
@pytest.mark.integration
def test_end_to_end_nine_task_pipeline(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = f"pytest_airflow9_e2e_{uuid.uuid4().hex[:8]}"
    cities = ["Delhi", "Mumbai", "Bengaluru", "Chennai", "Hyderabad", "Kolkata"]

    try:
        t1 = task_check_api_availability(
            run_id=test_run_id,
            conf={"mode": "forecast"},
            engine=engine,
        )
        assert t1["postgres_healthy"] is True
        if not t1["open_meteo_healthy"]:
            pytest.skip("Open-Meteo API preflight unreachable in current network environment.")

        try:
            t2 = task_extract_weather_data(
                run_id=test_run_id,
                conf={"mode": "forecast", "cities": cities},
                bronze_dir=tmp_path / "bronze",
                engine=engine,
                persist_immediately=False,
            )
        except (ExtractionError, OpenMeteoRetryableError, OpenMeteoTimeoutError) as exc:
            err_text = str(exc)
            if any(
                token in err_text
                for token in ("NameResolutionError", "getaddrinfo failed", "ConnectionError", "timed out")
            ):
                pytest.skip(f"Open-Meteo API became unreachable during E2E test: {exc}")
            raise
        assert t2["cities_succeeded"] == 6
        assert Path(t2["staging_file_path"]).is_file()

        t3 = task_store_raw_data(
            run_id=test_run_id,
            staging_file_path=t2["staging_file_path"],
            bronze_dir=tmp_path / "bronze",
            write_to_s3=False,
            engine=engine,
        )
        assert t3["stored_records"] == 6
        assert len(t3["raw_ids"]) == 6

        t4 = task_validate_raw_data(
            run_id=test_run_id,
            source_run_id=test_run_id,
            engine=engine,
        )
        assert t4["bronze_records_validated"] == 6

        t5 = task_transform_weather_data(
            run_id=test_run_id,
            source_run_id=test_run_id,
            silver_dir=tmp_path / "silver",
            engine=engine,
        )
        assert t5["silver_rows"] > 0
        assert Path(t5["silver_file_path"]).is_file()

        t6 = task_load_postgresql(
            run_id=test_run_id,
            silver_file_path=t5["silver_file_path"],
            engine=engine,
        )
        assert t6["fact_upserted"] == t5["silver_rows"]

        t7 = task_run_data_quality_checks(
            run_id=test_run_id,
            engine=engine,
            run_dbt_tests=False,
        )
        assert t7["is_valid"] is True

        t8 = task_execute_dbt_models(
            run_id=test_run_id,
            run_tests=True,
            engine=engine,
        )
        assert t8["returncode"] == 0
        assert t8["test_returncode"] == 0

        t9 = task_generate_pipeline_report(
            run_id=test_run_id,
            report_dir=tmp_path / "reports",
            engine=engine,
        )
        report_file = Path(t9["report_path"])
        assert report_file.is_file()
        report_data = json.loads(report_file.read_text(encoding="utf-8"))
        logged_tasks = {row["task_name"]: row["status"] for row in report_data["tasks_logged"]}
        assert logged_tasks == {
            "check_api_availability": "SUCCESS",
            "extract_weather_data": "SUCCESS",
            "store_raw_data": "SUCCESS",
            "validate_raw_data": "SUCCESS",
            "transform_weather_data": "SUCCESS",
            "load_postgresql": "SUCCESS",
            "run_data_quality_checks": "SUCCESS",
            "execute_dbt_models": "SUCCESS",
        }
        with engine.connect() as conn:
            report_status = conn.execute(
                text(
                    """
                    SELECT status FROM monitoring.pipeline_execution_logs
                    WHERE run_id = :run_id AND task_name = 'generate_pipeline_report'
                    """
                ),
                {"run_id": test_run_id},
            ).scalar_one()
        assert report_status == "SUCCESS"
    finally:
        with get_connection(engine=engine) as conn:
            conn.execute(
                text("DELETE FROM monitoring.data_quality_results WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
        reset_engine()
