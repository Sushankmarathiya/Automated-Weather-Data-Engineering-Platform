"""Unit and integration tests for DATAFLOW Silver transformation, validation, and DB loading."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text

from database.connection import check_connection, get_connection, get_engine, initialize_schema, reset_engine
from ingestion.api_client import CITIES_BY_NAME, RawExtractionPayload
from ingestion.raw_storage import compute_payload_hash, save_bronze_db
from transformation.clean import SILVER_COLUMNS, clean_bronze_records
from transformation.transform import (
    load_silver_dataset,
    save_silver_dataset,
    transform_and_load,
)
from transformation.validation import (
    DataValidationError,
    validate_raw_records,
    validate_silver_dataframe,
)


def _make_bronze_record(
    *,
    raw_id: int = 1,
    run_id: str = "test_run",
    city_name: str = "Delhi",
    endpoint_type: str = "forecast",
    latitude: float = 28.6139,
    longitude: float = 77.2090,
    extracted_at: datetime | None = None,
    hourly: dict | None = None,
) -> dict:
    return {
        "id": raw_id,
        "run_id": run_id,
        "city_name": city_name,
        "source_system": "open-meteo",
        "endpoint_type": endpoint_type,
        "request_url": "https://api.open-meteo.com/v1/forecast",
        "latitude": latitude,
        "longitude": longitude,
        "extracted_at": extracted_at or datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc),
        "payload": {
            "latitude": latitude,
            "longitude": longitude,
            "hourly": hourly
            or {
                "time": ["2026-12-08T00:00", "2026-12-08T01:00", "2026-12-08T02:00"],
                "temperature_2m": [20.0, 19.0, 18.0],
                "relative_humidity_2m": [60, 62, 64],
                "precipitation": [0.0, 0.5, 0.0],
                "wind_speed_10m": [5.0, 6.0, 5.5],
                "weather_code": [1, 3, 2],
            },
        },
    }


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_validate_raw_records_passes_valid_batch() -> None:
    records = [_make_bronze_record()]
    report = validate_raw_records(records, run_id="r1")
    assert report.is_valid is True
    assert len(report.failed_checks) == 0


def test_validate_raw_records_catches_errors() -> None:
    empty_report = validate_raw_records([], run_id="r_empty")
    assert empty_report.is_valid is False

    bad_records = [
        _make_bronze_record(
            raw_id=10,
            latitude=150.0,  # out of range
            hourly={
                "time": ["2026-12-08T00:00", "2026-12-08T01:00"],
                "temperature_2m": [20.0],  # length mismatch
            },
        )
    ]
    bad_report = validate_raw_records(bad_records, run_id="r_bad")
    assert bad_report.is_valid is False
    failed_names = {c.check_name for c in bad_report.failed_checks}
    assert "bronze_hourly_array_lengths_consistent" in failed_names
    assert "bronze_coordinates_in_bounds" in failed_names


def test_clean_bronze_records_normalizes_dedups_and_handles_missing() -> None:
    older = _make_bronze_record(
        raw_id=1,
        city_name="  delhi ",
        extracted_at=datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc),
        hourly={
            "time": ["2026-12-08T00:00", "2026-12-08T01:00", "2026-12-08T02:00", "bad-ts"],
            "temperature_2m": [20.0, None, 22.0, 19.0],
            "relative_humidity_2m": [50.0, 140.0, 54.0, 60.0],  # 140 invalid -> interpolated to 52.0
            "precipitation": [None, -1.0, 0.4, 0.0],  # null/negative -> 0.0
            "wind_speed_10m": [4.0, 6.0, 8.0, 5.0],
            "weather_code": [1, None, 2, 1],
        },
    )
    newer_duplicate = _make_bronze_record(
        raw_id=2,
        city_name="DELHI",
        extracted_at=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc),
        hourly={
            "time": ["2026-12-08T02:00"],
            "temperature_2m": [23.5],
            "relative_humidity_2m": [55.0],
            "precipitation": [0.8],
            "wind_speed_10m": [9.0],
            "weather_code": [61],
        },
    )

    df = clean_bronze_records([older, newer_duplicate], run_id="clean_run")

    assert list(df.columns) == list(SILVER_COLUMNS)
    assert len(df) == 3  # bad-ts dropped, duplicate 02:00 deduplicated
    assert df["city_name"].unique().tolist() == ["Delhi"]
    assert str(df["observed_at"].dtype).startswith("datetime64")

    row_01 = df[df["observed_at"] == pd.Timestamp("2026-12-08T01:00:00Z")].iloc[0]
    assert row_01["temperature_c"] == pytest.approx(21.0)
    assert row_01["relative_humidity_pct"] == pytest.approx(52.0)
    assert row_01["precipitation_mm"] == pytest.approx(0.0)
    assert int(row_01["weather_code"]) == 1

    row_02 = df[df["observed_at"] == pd.Timestamp("2026-12-08T02:00:00Z")].iloc[0]
    assert int(row_02["raw_id"]) == 2
    assert row_02["temperature_c"] == pytest.approx(23.5)


def test_clean_bronze_records_empty_input() -> None:
    df = clean_bronze_records([])
    assert df.empty
    assert list(df.columns) == list(SILVER_COLUMNS)


def test_validate_silver_dataframe_catches_invalid_rows() -> None:
    valid_df = clean_bronze_records([_make_bronze_record()], run_id="r_silver")
    assert validate_silver_dataframe(valid_df, run_id="r_silver").is_valid is True

    bad_df = pd.concat([valid_df, valid_df.iloc[[0]]], ignore_index=True)
    bad_df.loc[bad_df.index[-1], "city_name"] = "Atlantis"
    bad_df.loc[0, "relative_humidity_pct"] = 120.0

    report = validate_silver_dataframe(bad_df, run_id="r_silver_bad")
    assert report.is_valid is False
    failed = {c.check_name for c in report.failed_checks}
    assert "silver_known_cities" in failed
    assert "silver_humidity_range" in failed


def test_save_and_load_silver_parquet_roundtrip(tmp_path: Path) -> None:
    df = clean_bronze_records([_make_bronze_record()], run_id="pq_run")
    saved_path = save_silver_dataset(df, run_id="pq_run", silver_dir=tmp_path)
    assert saved_path.exists()
    assert (tmp_path / "latest_weather_silver.parquet").exists()

    loaded = load_silver_dataset(saved_path)
    assert len(loaded) == len(df)
    assert list(loaded.columns) == list(df.columns)


def test_transform_and_load_unit_no_db(tmp_path: Path) -> None:
    raw = [_make_bronze_record(city_name="Mumbai", latitude=19.0760, longitude=72.8777)]
    summary = transform_and_load(
        run_id="unit_transform_1",
        silver_dir=tmp_path,
        write_to_disk=True,
        write_to_db=False,
        raw_records=raw,
    )
    assert summary.bronze_records_read == 1
    assert summary.silver_rows_processed == 3
    assert summary.raw_validation_passed is True
    assert summary.silver_validation_passed is True
    assert summary.silver_file_path is not None and summary.silver_file_path.exists()


def test_transform_and_load_raises_on_invalid_raw(tmp_path: Path) -> None:
    with pytest.raises(DataValidationError):
        transform_and_load(
            run_id="unit_fail",
            silver_dir=tmp_path,
            write_to_disk=False,
            write_to_db=False,
            raw_records=[],
        )


# ==============================================================================
# INTEGRATION TESTS (Live PostgreSQL)
# ==============================================================================


@pytest.mark.integration
def test_silver_and_fact_idempotent_postgres_load(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = "pytest_phase4_idempotent"
    # Use historical far-future timestamps isolated from live weather runs
    test_payload = {
        "latitude": 28.6139,
        "longitude": 77.2090,
        "hourly": {
            "time": ["2099-01-01T00:00", "2099-01-01T01:00", "2099-01-01T02:00"],
            "temperature_2m": [21.1, 20.5, 19.8],
            "relative_humidity_2m": [55, 58, 60],
            "precipitation": [0.0, 0.2, 0.0],
            "wind_speed_10m": [6.2, 5.9, 5.4],
            "weather_code": [1, 2, 1],
        },
    }

    try:
        extraction = RawExtractionPayload(
            city=CITIES_BY_NAME["delhi"],
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast?test=phase4",
            payload=test_payload,
            extracted_at=datetime.now(timezone.utc),
        )
        raw_id, _ = save_bronze_db(
            extraction=extraction,
            run_id=test_run_id,
            payload_hash=compute_payload_hash(test_payload),
            engine=engine,
        )
        assert raw_id is not None

        summary1 = transform_and_load(
            run_id=test_run_id,
            source_run_id=test_run_id,
            silver_dir=tmp_path,
            engine=engine,
            write_to_disk=True,
            write_to_db=True,
        )
        assert summary1.silver_rows_processed == 3
        assert summary1.silver_rows_upserted == 3
        assert summary1.fact_rows_upserted == 3

        # Re-run with the exact same source data to verify idempotency (no duplicates)
        summary2 = transform_and_load(
            run_id=test_run_id,
            source_run_id=test_run_id,
            silver_dir=tmp_path,
            engine=engine,
            write_to_disk=True,
            write_to_db=True,
        )
        assert summary2.silver_rows_upserted == 3

        with engine.connect() as conn:
            stg_count = conn.execute(
                text("SELECT COUNT(*) FROM silver.stg_weather WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            ).scalar_one()
            fact_count = conn.execute(
                text("SELECT COUNT(*) FROM gold.fact_weather WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            ).scalar_one()
            dq_count = conn.execute(
                text("SELECT COUNT(*) FROM monitoring.data_quality_results WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            ).scalar_one()

        assert stg_count == 3
        assert fact_count == 3
        assert dq_count > 0
    finally:
        with get_connection(engine=engine) as conn:
            conn.execute(
                text("DELETE FROM gold.fact_weather WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM silver.stg_weather WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM bronze.raw_weather_data WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM monitoring.data_quality_results WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            # Recompute daily summary after removing synthetic 2099 test rows
            conn.execute(
                text("DELETE FROM gold.daily_weather_summary WHERE summary_date = DATE '2099-01-01'")
            )
        reset_engine()
