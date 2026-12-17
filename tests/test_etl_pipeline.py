"""Comprehensive unit and integration tests for modular DATAFLOW ETL pipeline."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
from sqlalchemy import text

from database import check_connection, get_connection, get_engine, initialize_schema, reset_engine
from ingestion.api_client import CITIES_BY_NAME, OpenMeteoClient, RawExtractionPayload
from transformation import (
    SILVER_COLUMNS,
    DataValidationError,
    ETLError,
    ETLConfig,
    LoadError,
    TransformationError,
    clean_bronze_records,
    load_silver_to_postgres,
    run_etl_pipeline,
    validate_raw_records,
    validate_silver_dataframe,
)
from transformation.pipeline_tasks import _safe_log_failure_event


def _extended_bronze_record(
    *,
    raw_id: int = 101,
    run_id: str = "etl_unit_run",
    city_name: str = "Delhi",
    hourly: dict | None = None,
) -> dict:
    return {
        "id": raw_id,
        "run_id": run_id,
        "city_name": city_name,
        "source_system": "open-meteo",
        "endpoint_type": "forecast",
        "request_url": "https://api.open-meteo.com/v1/forecast",
        "latitude": 28.6519,
        "longitude": 77.2315,
        "extracted_at": datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc),
        "payload": {
            "latitude": 28.6519,
            "longitude": 77.2315,
            "hourly": hourly
            or {
                "time": ["2026-12-15T00:00", "2026-12-15T01:00", "2026-12-15T02:00"],
                "temperature_2m": [20.0, 25.0, 30.0],
                "relative_humidity_2m": [60, 55, 50],
                "precipitation": [0.0, 1.2, 0.0],
                "rain": [0.0, 1.2, 0.0],
                "wind_speed_10m": [5.0, 14.0, 22.0],
                "wind_direction_10m": [270, 280, 290],
                "surface_pressure": [990.1, 990.5, 990.2],
                "pressure_msl": [1015.0, 1015.4, 1015.1],
                "weather_code": [0, 61, 2],
            },
        },
    }


# ==============================================================================
# UNIT TESTS (Config, Transform, Derived Metrics, DQ Checks, Rollback)
# ==============================================================================


def test_etl_config_and_exception_hierarchy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATA_SILVER_DIR", str(tmp_path / "silver"))
    monkeypatch.setenv("ETL_DB_BATCH_SIZE", "500")
    monkeypatch.setenv("ETL_INTERPOLATION_MAX_GAP_HOURS", "1")
    monkeypatch.setenv("ETL_SYNC_NORMALIZED_SCHEMA", "false")

    cfg = ETLConfig.from_env()
    assert cfg.silver_dir == tmp_path / "silver"
    assert cfg.db_batch_size == 500
    assert cfg.interpolation_max_gap_hours == 1
    assert cfg.sync_normalized_schema is False

    assert issubclass(TransformationError, ETLError)
    assert issubclass(LoadError, ETLError)
    assert issubclass(DataValidationError, (ETLError, ValueError))


def test_clean_computes_derived_metrics_and_respects_time_gaps() -> None:
    record = _extended_bronze_record(
        hourly={
            "time": [
                "2026-12-15T00:00",
                "2026-12-15T01:00",
                "2026-12-15T02:00",
                "2026-12-15T08:00",  # 6-hour gap before this
                "2026-12-15T09:00",
                "2026-12-15T10:00",
            ],
            "temperature_2m": [16.0, None, 18.0, 24.0, None, 26.0],
            "relative_humidity_2m": [70, 65, 60, 50, 52, 54],
            "precipitation": [0.0, 2.5, 0.0, 0.0, 0.0, 0.0],
            "rain": [0.0, 2.5, 0.0, 0.0, 0.0, 0.0],
            "wind_speed_10m": [1.0, 12.0, 25.0, 8.0, 9.0, 10.0],
            "wind_direction_10m": [180, 190, 200, 210, 220, 230],
            "surface_pressure": [990.0, 990.2, 990.4, 991.0, 991.2, 991.4],
            "pressure_msl": [1015.0, 1015.2, 1015.4, 1016.0, 9999.0, 1016.2],  # 9999 -> NaN -> 1016.1
            "weather_code": [0, 61, 2, 1, 2, 3],
        }
    )

    df = clean_bronze_records([record], run_id="derived_test")
    assert list(df.columns) == list(SILVER_COLUMNS)
    assert len(df) == 6

    # Contiguous 01:00 gap interpolated cleanly; 09:00 contiguous within afternoon block also interpolated
    assert df.loc[1, "temperature_c"] == pytest.approx(17.0)
    assert df.loc[4, "temperature_c"] == pytest.approx(25.0)
    assert df.loc[4, "pressure_msl_hpa"] == pytest.approx(1016.1)

    # Disconnected block check: if 01:00 was missing across a 6h gap
    gap_record = _extended_bronze_record(
        hourly={
            "time": ["2026-12-15T00:00", "2026-12-15T05:00", "2026-12-15T10:00"],
            "temperature_2m": [15.0, None, 30.0],
            "relative_humidity_2m": [50, 50, 50],
            "precipitation": [0.0, 0.0, 0.0],
            "wind_speed_10m": [5.0, 5.0, 5.0],
            "weather_code": [0, 0, 0],
        }
    )
    gap_df = clean_bronze_records([gap_record], run_id="gap_test")
    assert pd.isna(gap_df.loc[1, "temperature_c"])

    # Derived weather metrics checks
    assert df.loc[0, "weather_condition"] == "Clear sky"
    assert df.loc[1, "weather_condition"] == "Slight rain"
    assert int(df.loc[1, "is_rainy_hour"]) == 1
    assert int(df.loc[0, "is_rainy_hour"]) == 0
    assert df.loc[0, "thermal_comfort_band"] == "Cool"
    assert df.loc[3, "thermal_comfort_band"] == "Comfortable"
    assert df.loc[0, "wind_beaufort_category"] == "Calm"
    assert df.loc[1, "wind_beaufort_category"] == "Light Breeze"
    assert df.loc[2, "wind_beaufort_category"] == "Moderate Breeze"
    assert pd.notna(df.loc[0, "apparent_temperature_c"])


def test_data_quality_catches_all_required_error_categories() -> None:
    # 1. Raw validation catches missing location identifier & invalid timestamps
    bad_raw = _extended_bronze_record(
        city_name="",
        hourly={
            "time": ["bad-timestamp"],
            "temperature_2m": [20.0],
        },
    )
    raw_report = validate_raw_records([bad_raw], run_id="dq_raw")
    raw_failed = {c.check_name for c in raw_report.failed_checks}
    assert "bronze_location_identifiers_present" in raw_failed
    assert "bronze_valid_timestamps" in raw_failed

    # 2. Silver validation catches: missing values (all null), duplicates, invalid temp, negative humidity, invalid timestamp, missing location
    base_df = clean_bronze_records([_extended_bronze_record()], run_id="dq_silver")
    corrupt_df = pd.concat(
        [base_df, base_df.iloc[[0]], base_df.iloc[[1]]],
        ignore_index=True,
    )
    # Row 0 and Row 3 share identical natural key (Delhi, 00:00Z, forecast) -> duplicate
    corrupt_df.loc[0, "temperature_c"] = 99.0  # invalid temp > 65
    corrupt_df.loc[1, "relative_humidity_pct"] = -10.0  # negative humidity
    corrupt_df.loc[2, "observed_at"] = pd.Timestamp("1890-01-01T00:00:00Z")  # invalid historical timestamp
    corrupt_df.loc[4, "city_name"] = ""  # missing location identifier
    corrupt_df["wind_speed_kmh"] = pd.NA  # 100% missing metric column

    silver_report = validate_silver_dataframe(corrupt_df, run_id="dq_silver")
    failed = {c.check_name for c in silver_report.failed_checks}
    assert "silver_no_duplicate_keys" in failed
    assert "silver_temperature_range" in failed
    assert "silver_humidity_range" in failed
    assert "silver_valid_timestamps" in failed
    assert "silver_known_cities" in failed
    assert "silver_missing_values_audit" in failed


def test_loader_rolls_back_transaction_and_raises_load_error() -> None:
    df = clean_bronze_records([_extended_bronze_record()], run_id="rollback_test")

    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = RuntimeError("DB write timeout")
    mock_raw_conn = MagicMock()
    mock_raw_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_engine = MagicMock()
    mock_engine.raw_connection.return_value = mock_raw_conn

    with pytest.raises(LoadError, match="Failed upserting Silver rows"):
        load_silver_to_postgres(df, engine=mock_engine, batch_size=100)

    mock_raw_conn.rollback.assert_called_once()
    mock_raw_conn.close.assert_called_once()


def test_safe_log_failure_event_never_masks_root_error() -> None:
    failing_engine = MagicMock()
    failing_engine.begin.side_effect = RuntimeError("Monitoring DB unavailable")

    # Should warn cleanly without raising when called inside an exception block
    _safe_log_failure_event(
        run_id="err_run",
        task_name="transform_weather_data",
        status="FAILED",
        started_at=datetime.now(timezone.utc),
        finished_at=datetime.now(timezone.utc),
        error_message="Upstream failure",
        engine=failing_engine,
    )


# ==============================================================================
# INTEGRATION TEST (Full Local Modular ETL Execution against Live PostgreSQL)
# ==============================================================================


@pytest.mark.integration
def test_full_local_run_etl_pipeline_against_postgres(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = f"pytest_etl_full_{uuid.uuid4().hex[:8]}"
    mock_client = MagicMock(spec=OpenMeteoClient)
    now = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)

    def _fake_forecast(city):
        return RawExtractionPayload(
            city=city,
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast?test=etl",
            payload={
                "latitude": city.latitude,
                "longitude": city.longitude,
                "hourly": {
                    "time": ["2097-05-01T00:00", "2097-05-01T01:00"],
                    "temperature_2m": [27.5, 26.8],
                    "relative_humidity_2m": [55, 58],
                    "precipitation": [0.0, 0.4],
                    "rain": [0.0, 0.4],
                    "wind_speed_10m": [8.5, 9.2],
                    "wind_direction_10m": [260, 265],
                    "surface_pressure": [990.0, 990.1],
                    "pressure_msl": [1011.2, 1011.3],
                    "weather_code": [1, 61],
                },
            },
            extracted_at=now,
        )

    mock_client.fetch_forecast.side_effect = _fake_forecast

    try:
        result = run_etl_pipeline(
            mode="forecast",
            cities=["Delhi", "Mumbai"],
            run_id=test_run_id,
            bronze_dir=tmp_path / "bronze",
            silver_dir=tmp_path / "silver",
            client=mock_client,
            engine=engine,
            write_to_disk=True,
            write_to_db=True,
            write_to_s3=False,
        )

        assert result["run_id"] == test_run_id
        assert result["extraction"]["total_hourly_records"] == 4
        assert result["transformation"]["silver_rows_upserted"] == 4
        assert result["transformation"]["fact_rows_upserted"] == 4
        assert result["transformation"]["raw_validation_passed"] is True
        assert result["transformation"]["silver_validation_passed"] is True
    finally:
        with get_connection(engine=engine) as conn:
            for table_stmt in (
                "DELETE FROM gold.fact_weather WHERE run_id = :run_id",
                "DELETE FROM silver.stg_weather WHERE run_id = :run_id",
                "DELETE FROM bronze.raw_weather_data WHERE run_id = :run_id",
                "DELETE FROM monitoring.data_quality_results WHERE run_id = :run_id",
                "DELETE FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id",
            ):
                conn.execute(text(table_stmt), {"run_id": test_run_id})
            conn.execute(
                text("DELETE FROM gold.daily_weather_summary WHERE summary_date = DATE '2097-05-01'")
            )
            has_norm = conn.execute(
                text("SELECT to_regclass('public.weather_observations') IS NOT NULL")
            ).scalar_one()
            if has_norm:
                conn.execute(
                    text("DELETE FROM public.weather_observations WHERE run_id = :run_id"),
                    {"run_id": test_run_id},
                )
                conn.execute(
                    text("DELETE FROM public.weather_raw WHERE run_id = :run_id"),
                    {"run_id": test_run_id},
                )
                conn.execute(
                    text("DELETE FROM public.pipeline_runs WHERE run_id = :run_id"),
                    {"run_id": test_run_id},
                )
        reset_engine()
