"""Unit and end-to-end integration tests for Airflow DAG and pipeline task handlers."""

from __future__ import annotations

import importlib.util
import json
import sys
import types
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text

from database.connection import check_connection, get_connection, get_engine, initialize_schema, reset_engine
from transformation.pipeline_tasks import (
    resolve_dbt_executable,
    sanitize_run_id,
    task_extract_weather_data,
    task_generate_pipeline_report,
    task_load_to_postgres,
    task_run_data_quality_checks,
    task_run_dbt_models,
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
            self.downstream_task_ids = set()
            self.upstream_task_ids = set()
            if _FakeDAG.active_dag is not None:
                _FakeDAG.active_dag.tasks[task_id] = self

        def __rshift__(self, other):
            self.downstream_task_ids.add(other.task_id)
            other.upstream_task_ids.add(self.task_id)
            return other

    airflow_mod.DAG = _FakeDAG
    python_mod.PythonOperator = _FakePythonOperator

    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators", operators_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", python_mod)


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


def test_airflow_dag_structure_and_dependencies(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_airflow_stub_if_missing(monkeypatch)
    dag_path = Path(__file__).resolve().parent.parent / "airflow" / "dags" / "weather_data_pipeline.py"
    spec = importlib.util.spec_from_file_location("weather_data_pipeline_dag", dag_path)
    assert spec is not None and spec.loader is not None
    dag_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dag_module)
    dag = dag_module.dag

    assert dag.dag_id == "weather_data_pipeline"

    expected_order = [
        "extract_weather_data",
        "validate_raw_data",
        "transform_weather_data",
        "load_to_postgres",
        "run_dbt_models",
        "run_data_quality_checks",
        "generate_pipeline_report",
    ]
    assert list(dag.tasks.keys()) == expected_order

    for upstream, downstream in zip(expected_order, expected_order[1:]):
        assert downstream in dag.tasks[upstream].downstream_task_ids
        assert upstream in dag.tasks[downstream].upstream_task_ids

    if hasattr(dag, "kwargs"):
        assert dag.kwargs["schedule"] == "@daily"
        assert dag.kwargs["catchup"] is False
        assert dag.kwargs["max_active_runs"] == 1
        assert dag.kwargs["default_args"]["retries"] == 3
    else:
        assert dag.schedule_interval == "@daily" or dag.schedule == "@daily"
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        assert dag.default_args["retries"] == 3


# ==============================================================================
# END-TO-END INTEGRATION TEST (7 Pipeline Tasks against Live Services)
# ==============================================================================


@pytest.mark.integration
def test_end_to_end_seven_task_pipeline(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = f"pytest_phase6_e2e_{uuid.uuid4().hex[:8]}"
    try:
        t1 = task_extract_weather_data(
            run_id=test_run_id,
            conf={
                "mode": "forecast",
                "cities": ["Delhi", "Mumbai", "Bengaluru", "Chennai", "Hyderabad", "Kolkata"],
            },
            bronze_dir=tmp_path / "bronze",
            engine=engine,
        )
        assert t1["cities_succeeded"] == 6

        t2 = task_validate_raw_data(run_id=test_run_id, engine=engine)
        assert t2["bronze_records_validated"] >= 2

        t3 = task_transform_weather_data(
            run_id=test_run_id,
            silver_dir=tmp_path,
            engine=engine,
        )
        assert t3["silver_rows"] > 0
        assert Path(t3["silver_file_path"]).is_file()

        t4 = task_load_to_postgres(
            run_id=test_run_id,
            silver_file_path=t3["silver_file_path"],
            engine=engine,
        )
        assert t4["fact_upserted"] == t3["silver_rows"]

        t5 = task_run_dbt_models(run_id=test_run_id, engine=engine)
        assert t5["returncode"] == 0

        t6 = task_run_data_quality_checks(run_id=test_run_id, engine=engine)
        assert t6["is_valid"] is True

        t7 = task_generate_pipeline_report(
            run_id=test_run_id,
            report_dir=tmp_path,
            engine=engine,
        )
        report_file = Path(t7["report_path"])
        assert report_file.is_file()
        report_data = json.loads(report_file.read_text(encoding="utf-8"))
        logged_tasks = {row["task_name"]: row["status"] for row in report_data["tasks_logged"]}
        assert logged_tasks == {
            "extract_weather_data": "SUCCESS",
            "validate_raw_data": "SUCCESS",
            "transform_weather_data": "SUCCESS",
            "load_to_postgres": "SUCCESS",
            "run_dbt_models": "SUCCESS",
            "run_data_quality_checks": "SUCCESS",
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
