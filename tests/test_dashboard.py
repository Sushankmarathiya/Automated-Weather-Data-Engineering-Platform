"""Unit and live PostgreSQL integration tests for the DATAFLOW Streamlit dashboard."""

from __future__ import annotations

import py_compile
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
from sqlalchemy.exc import OperationalError

import plotly.express as px

from dashboard.components.motion_widgets import (
    apply_bright_motion_layout,
    build_timelapse_comparison_figure,
    style_spline_area_traces,
)
from dashboard.queries import (
    FilteredWeatherKPIs,
    MonitoringSummary,
    OverviewKPIs,
    PipelineStatusOverview,
    fetch_available_cities,
    fetch_city_catalog,
    fetch_city_comparison,
    fetch_daily_temperature_analytics,
    fetch_daily_weather_trends,
    fetch_data_quality_results,
    fetch_enriched_hourly_observations,
    fetch_filtered_weather_kpis,
    fetch_hourly_weather,
    fetch_live_weather_snapshot,
    fetch_location_comparison_analytics,
    fetch_monitoring_summary,
    fetch_monthly_weather_trends,
    fetch_observation_date_bounds,
    fetch_overview_kpis,
    fetch_pipeline_execution_history,
    fetch_pipeline_status_overview,
    resolve_weather_condition,
)
from database.connection import check_connection, get_engine, initialize_schema, reset_engine

APP_PATH = Path(__file__).resolve().parent.parent / "dashboard" / "app.py"
STYLES_PATH = Path(__file__).resolve().parent.parent / "dashboard" / "styles.py"
WIDGETS_PATH = Path(__file__).resolve().parent.parent / "dashboard" / "components" / "motion_widgets.py"
STREAMLIT_CONFIG_PATH = Path(__file__).resolve().parent.parent / ".streamlit" / "config.toml"


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_dashboard_app_compiles_cleanly() -> None:
    for path in (APP_PATH, STYLES_PATH, WIDGETS_PATH):
        assert path.is_file()
        py_compile.compile(str(path), doraise=True)
    assert STREAMLIT_CONFIG_PATH.is_file()
    cfg_text = STREAMLIT_CONFIG_PATH.read_text(encoding="utf-8")
    assert 'base = "light"' in cfg_text
    assert 'backgroundColor = "#FFFFFF"' in cfg_text


def test_motion_plotly_wrappers_and_timelapse() -> None:
    df = pd.DataFrame(
        [
            {
                "city_name": "Delhi",
                "state": "Delhi (NCT)",
                "observation_date": "2026-12-08",
                "avg_temperature_c": 20.5,
                "avg_humidity_pct": 55.0,
                "total_precipitation_mm": 0.0,
                "avg_wind_speed_kmh": 6.5,
            },
            {
                "city_name": "Delhi",
                "state": "Delhi (NCT)",
                "observation_date": "2026-12-09",
                "avg_temperature_c": 21.8,
                "avg_humidity_pct": 52.0,
                "total_precipitation_mm": 0.4,
                "avg_wind_speed_kmh": 7.1,
            },
        ]
    )
    fig = px.line(df, x="observation_date", y="avg_temperature_c", color="city_name")
    style_spline_area_traces(fig, add_gradient_fill=True)
    apply_bright_motion_layout(fig, height=360)

    assert fig.data[0].line.shape == "spline"
    assert fig.data[0].fill == "tozeroy"
    assert fig.layout.transition.duration == 600

    timelapse = build_timelapse_comparison_figure(
        hourly_df=pd.DataFrame(),
        daily_df=df,
        selected_cities=["Delhi"],
    )
    assert timelapse is not None
    assert len(timelapse.frames) == 2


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
    assert fetch_enriched_hourly_observations(cities=[]).empty
    assert fetch_live_weather_snapshot(cities=[]).empty
    assert fetch_daily_weather_trends(cities=[]).empty
    assert fetch_daily_temperature_analytics(cities=[]).empty
    assert fetch_monthly_weather_trends(cities=[]).empty
    assert fetch_location_comparison_analytics(cities=[]).empty
    assert fetch_city_comparison(cities=[]).empty
    fkpis = fetch_filtered_weather_kpis(cities=[])
    assert isinstance(fkpis, FilteredWeatherKPIs)
    assert fkpis.total_observations == 0


def test_dashboard_exposes_seven_weather_intelligence_sections() -> None:
    source = APP_PATH.read_text(encoding="utf-8")
    assert "DataFlow – Weather Intelligence Platform" in source
    for section in (
        "Overview",
        "Live Weather",
        "Historical Analysis",
        "Location Comparison",
        "Weather Trends",
        "Data Quality",
        "Pipeline Monitoring",
    ):
        assert f'"{section}"' in source


def test_resolve_weather_condition_and_fallbacks(monkeypatch: pytest.MonkeyPatch) -> None:
    assert resolve_weather_condition(0) == "Clear sky"
    assert resolve_weather_condition(63) == "Moderate rain"
    assert resolve_weather_condition(None) == "Unknown"

    monthly_fallback = pd.DataFrame(
        [
            {
                "city_name": "Delhi",
                "state": "Delhi (NCT)",
                "observation_month": "2026-11-01",
                "data_type": "archive",
                "avg_temperature_c": 22.0,
                "max_temperature_c": 28.0,
                "min_temperature_c": 15.0,
                "avg_humidity_pct": 55.0,
                "total_precipitation_mm": 4.2,
                "rainy_days_count": 1,
                "avg_wind_speed_kmh": 6.4,
                "max_wind_speed_kmh": 14.0,
                "observation_count": 24,
            },
            {
                "city_name": "Delhi",
                "state": "Delhi (NCT)",
                "observation_month": "2026-12-01",
                "data_type": "archive",
                "avg_temperature_c": 18.5,
                "max_temperature_c": 24.0,
                "min_temperature_c": 11.0,
                "avg_humidity_pct": 60.0,
                "total_precipitation_mm": 0.0,
                "rainy_days_count": 0,
                "avg_wind_speed_kmh": 5.8,
                "max_wind_speed_kmh": 12.0,
                "observation_count": 24,
            },
        ]
    )

    def _fake_read_df(query: str, params=None, engine=None):
        if "mart_monthly_weather_trends" in query:
            raise OperationalError("mart missing", {}, Exception("undefined table"))
        return monthly_fallback

    monkeypatch.setattr("dashboard.queries._read_df", _fake_read_df)
    res = fetch_monthly_weather_trends(cities=["Delhi"])
    assert len(res) == 2
    assert "mom_temp_delta_c" in res.columns
    assert res.iloc[1]["mom_temp_delta_c"] == -3.5


def test_fetch_pipeline_status_overview_computes_health() -> None:
    ts = datetime(2026, 12, 16, 5, 30, tzinfo=timezone.utc)
    mock_conn = MagicMock()
    mock_conn.execute.side_effect = [
        MagicMock(
            mappings=lambda: MagicMock(
                one=lambda: {
                    "total_executions": 14,
                    "successful_executions": 13,
                    "failed_executions": 1,
                    "total_records_extracted": 5000,
                    "total_records_loaded": 4950,
                    "last_successful_execution": ts,
                }
            )
        ),
        MagicMock(scalar_one_or_none=lambda: "SUCCESS"),
        MagicMock(
            mappings=lambda: MagicMock(
                one=lambda: {
                    "total_checks": 10,
                    "pass_checks": 9,
                    "warn_checks": 1,
                    "fail_checks": 0,
                }
            )
        ),
        MagicMock(scalar_one=lambda: 4950),
        MagicMock(
            mappings=lambda: MagicMock(
                one=lambda: {
                    "failed_runs": 1,
                    "total_loaded": 4950,
                    "last_success": ts,
                }
            )
        ),
        MagicMock(scalar_one_or_none=lambda: "SUCCESS"),
    ]
    mock_engine = MagicMock()
    mock_engine.connect.return_value.__enter__.return_value = mock_conn

    status = fetch_pipeline_status_overview(engine=mock_engine)
    assert isinstance(status, PipelineStatusOverview)
    assert status.last_successful_execution == ts
    assert status.current_pipeline_status == "SUCCESS"
    assert status.total_records_ingested == 5000
    assert status.failed_pipeline_executions == 1
    assert status.data_quality_status == "WARN"
    assert status.dq_pass_rate == 90.0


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

    fkpis = fetch_filtered_weather_kpis(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert isinstance(fkpis, FilteredWeatherKPIs)
    assert fkpis.total_observations >= 0

    live_snap = fetch_live_weather_snapshot(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert isinstance(live_snap, pd.DataFrame)

    monthly_df = fetch_monthly_weather_trends(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert isinstance(monthly_df, pd.DataFrame)

    loc_df = fetch_location_comparison_analytics(cities=["Delhi", "Mumbai"], engine=pg_engine)
    assert isinstance(loc_df, pd.DataFrame)

    pipe_status = fetch_pipeline_status_overview(engine=pg_engine)
    assert isinstance(pipe_status, PipelineStatusOverview)

    dq_df = fetch_data_quality_results(limit=20, engine=pg_engine)
    assert isinstance(dq_df, pd.DataFrame)
