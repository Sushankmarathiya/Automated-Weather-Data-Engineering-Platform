"""Unit and live PostgreSQL integration tests for the DATAFLOW Streamlit dashboard."""

from __future__ import annotations

import py_compile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
from sqlalchemy.exc import OperationalError

from dashboard.queries import (
    MonitoringSummary,
    OverviewKPIs,
    fetch_available_cities,
    fetch_city_catalog,
    fetch_city_comparison,
    fetch_daily_weather_trends,
    fetch_data_quality_results,
    fetch_hourly_weather,
    fetch_monitoring_summary,
    fetch_observation_date_bounds,
    fetch_overview_kpis,
    fetch_pipeline_execution_history,
)
from database.connection import check_connection, get_engine, initialize_schema, reset_engine

APP_PATH = Path(__file__).resolve().parent.parent / "dashboard" / "app.py"


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_dashboard_app_compiles_cleanly() -> None:
    assert APP_PATH.is_file()
    py_compile.compile(str(APP_PATH), doraise=True)


def test_fetch_overview_kpis_handles_zero_runs() -> None:
    mock_conn = MagicMock()
    mock_conn.execute.side_effect = [
        MagicMock(mappings=lambda: MagicMock(one=lambda: {"total_records": 0, "avg_temp": None})),
        MagicMock(scalar_one=lambda: 6),
        MagicMock(scalar_one=lambda: None),
        MagicMock(mappings=lambda: MagicMock(one=lambda: {"terminal_count": 0, "success_count": 0})),
    ]
    mock_engine = MagicMock()
    mock_engine.connect.return_value.__enter__.return_value = mock_conn

    kpis = fetch_overview_kpis(engine=mock_engine)
    assert isinstance(kpis, OverviewKPIs)
    assert kpis.total_weather_records == 0
    assert kpis.total_cities == 6
    assert kpis.pipeline_success_rate == 0.0
    assert kpis.avg_temperature_c is None


def test_fetch_daily_weather_trends_falls_back_on_missing_mart(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    fallback_df = pd.DataFrame(
        [
            {
                "city_name": "Delhi",
                "state": "Delhi",
                "observation_date": "2026-12-08",
                "data_type": "all",
                "avg_temperature_c": 21.5,
            }
        ]
    )

    def _fake_read_df(query: str, params=None, engine=None):
        calls.append(query)
        if "mart_city_weather_trends" in query:
            raise OperationalError("mart missing", {}, Exception("undefined table"))
        return fallback_df

    monkeypatch.setattr("dashboard.queries._read_df", _fake_read_df)
    result = fetch_daily_weather_trends(cities=["Delhi"])
    assert len(calls) == 2
    assert "daily_weather_summary" in calls[1]
    assert len(result) == 1


def test_empty_city_selection_returns_empty_dataframe() -> None:
    assert fetch_hourly_weather(cities=[]).empty
    assert fetch_daily_weather_trends(cities=[]).empty
    assert fetch_city_comparison(cities=[]).empty


# ==============================================================================
# INTEGRATION TESTS (Live PostgreSQL)
# ==============================================================================


@pytest.fixture(scope="module")
def pg_engine():
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)
    yield engine
    reset_engine()


@pytest.mark.integration
def test_dashboard_queries_against_live_postgres(pg_engine) -> None:
    cities = fetch_available_cities(engine=pg_engine)
    assert len(cities) == 238

    catalog = fetch_city_catalog(engine=pg_engine)
    assert len(catalog) == 238
    assert catalog["state"].nunique() == 36

    min_d, max_d = fetch_observation_date_bounds(engine=pg_engine)
    assert min_d is not None and max_d is not None and min_d <= max_d

    kpis = fetch_overview_kpis(engine=pg_engine)
    assert kpis.total_cities == 238
    assert kpis.total_weather_records > 0
    assert kpis.avg_temperature_c is not None
    assert isinstance(kpis.latest_ingestion_time, datetime) or kpis.latest_ingestion_time is None

    hourly = fetch_hourly_weather(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert not hourly.empty
    assert set(hourly["city_name"].unique()).issubset({"Delhi", "Mumbai"})

    trends = fetch_daily_weather_trends(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert not trends.empty

    comparison = fetch_city_comparison(engine=pg_engine)
    assert len(comparison) >= 6

    mon_summary = fetch_monitoring_summary(engine=pg_engine)
    assert isinstance(mon_summary, MonitoringSummary)
    assert mon_summary.total_executions >= 0

    exec_hist = fetch_pipeline_execution_history(limit=20, engine=pg_engine)
    assert isinstance(exec_hist, pd.DataFrame)

    dq_df = fetch_data_quality_results(limit=20, engine=pg_engine)
    assert isinstance(dq_df, pd.DataFrame)
