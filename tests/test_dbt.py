"""Unit and integration tests for DATAFLOW dbt project models and tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import text

from database.connection import check_connection, get_engine, initialize_schema, reset_engine

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_ROOT / "dbt_project"


def _dbt_executable() -> str:
    candidate = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if candidate.is_file():
        return str(candidate)
    return "dbt"


def _run_dbt_command(args: list[str], extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [_dbt_executable(), *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_dbt_project_structure_and_parse(tmp_path: Path) -> None:
    expected_models = [
        DBT_DIR / "models" / "staging" / "stg_cities.sql",
        DBT_DIR / "models" / "staging" / "stg_weather_observations.sql",
        DBT_DIR / "models" / "intermediate" / "int_weather_enriched.sql",
        DBT_DIR / "models" / "marts" / "mart_daily_city_weather.sql",
        DBT_DIR / "models" / "marts" / "mart_monthly_city_weather.sql",
        DBT_DIR / "models" / "marts" / "mart_city_weather_trends.sql",
    ]
    for path in expected_models:
        assert path.is_file(), f"Missing dbt model: {path}"

    # dbt parse validates YAML, Jinja, and model DAG without connecting to PostgreSQL
    proc = _run_dbt_command(
        ["parse", "--target-path", str(tmp_path / "target"), "--log-path", str(tmp_path / "logs")],
        extra_env={
            "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "localhost"),
            "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
            "POSTGRES_DB": os.getenv("POSTGRES_DB", "dataflow_dw"),
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "dataflow_user"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "dummy_parse_password"),
        },
    )
    assert proc.returncode == 0, f"dbt parse failed:\n{proc.stdout}\n{proc.stderr}"


# ==============================================================================
# INTEGRATION TESTS (Live PostgreSQL)
# ==============================================================================


@pytest.mark.integration
def test_dbt_run_and_test_against_postgres() -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    with engine.connect() as conn:
        stg_count = conn.execute(text("SELECT COUNT(*) FROM silver.stg_weather")).scalar_one()
    if stg_count == 0:
        pytest.skip("silver.stg_weather has no rows; run Phase 3/4 ETL before dbt integration test.")

    run_proc = _run_dbt_command(["run"])
    assert run_proc.returncode == 0, f"dbt run failed:\n{run_proc.stdout}\n{run_proc.stderr}"

    test_proc = _run_dbt_command(["test"])
    assert test_proc.returncode == 0, f"dbt test failed:\n{test_proc.stdout}\n{test_proc.stderr}"

    with engine.connect() as conn:
        daily_cnt = conn.execute(text("SELECT COUNT(*) FROM gold.mart_daily_city_weather")).scalar_one()
        monthly_cnt = conn.execute(text("SELECT COUNT(*) FROM gold.mart_monthly_city_weather")).scalar_one()
        trends_cnt = conn.execute(text("SELECT COUNT(*) FROM gold.mart_city_weather_trends")).scalar_one()

    assert daily_cnt > 0
    assert monthly_cnt > 0
    assert trends_cnt == daily_cnt
    reset_engine()
