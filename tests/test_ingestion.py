"""Unit and integration tests for DATAFLOW Bronze ingestion engine."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests
from sqlalchemy import text

from database.connection import check_connection, get_connection, get_engine, initialize_schema, reset_engine
from ingestion.api_client import (
    CITIES_BY_NAME,
    TRACKED_CITIES,
    OpenMeteoAPIError,
    OpenMeteoClient,
    OpenMeteoConfig,
    OpenMeteoRetryableError,
    RawExtractionPayload,
    resolve_cities,
)
from ingestion.extract import ExtractionError, extract_weather_data
from ingestion.raw_storage import compute_payload_hash, save_bronze_db, save_bronze_json


def _sample_open_meteo_payload(lat: float = 28.6139, lon: float = 77.2090) -> dict:
    return {
        "latitude": lat,
        "longitude": lon,
        "timezone": "GMT",
        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "relative_humidity_2m": "%",
            "precipitation": "mm",
            "wind_speed_10m": "km/h",
            "weather_code": "wmo code",
        },
        "hourly": {
            "time": ["2026-12-08T00:00", "2026-12-08T01:00"],
            "temperature_2m": [18.4, 17.9],
            "relative_humidity_2m": [62, 65],
            "precipitation": [0.0, 0.2],
            "wind_speed_10m": [6.4, 7.1],
            "weather_code": [1, 2],
        },
    }


def _mock_response(status_code: int, json_body: dict | None = None, text_body: str = "") -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = "https://api.open-meteo.com/v1/forecast?mock=1"
    resp.text = text_body
    if json_body is not None:
        resp.json.return_value = json_body
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_open_meteo_config_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPEN_METEO_TIMEOUT_SECONDS", "45")
    monkeypatch.setenv("OPEN_METEO_MAX_RETRIES", "5")
    monkeypatch.setenv("WEATHER_FORECAST_DAYS", "10")

    cfg = OpenMeteoConfig.from_env()
    assert cfg.timeout_seconds == 45
    assert cfg.max_retries == 5
    assert cfg.forecast_days == 10


def test_resolve_cities_all_subset_and_invalid() -> None:
    all_cities = resolve_cities()
    assert len(all_cities) == 238
    assert len({c.state for c in TRACKED_CITIES}) == 36
    assert {
        "Delhi",
        "Mumbai",
        "Bengaluru",
        "Chennai",
        "Hyderabad",
        "Kolkata",
        "Jaipur",
        "Leh",
        "Port Blair",
    }.issubset({c.city_name for c in TRACKED_CITIES})

    subset = resolve_cities(["delhi", "Mumbai", "DELHI", "Bangalore"])
    assert [c.city_name for c in subset] == ["Delhi", "Mumbai", "Bengaluru"]

    with pytest.raises(ValueError, match="Unsupported city"):
        resolve_cities(["Atlantis"])


def test_client_fetch_forecast_retries_on_503_then_succeeds() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = [
        _mock_response(503, text_body="Service Unavailable"),
        _mock_response(503, text_body="Service Unavailable"),
        _mock_response(200, json_body=_sample_open_meteo_payload()),
    ]

    cfg = OpenMeteoConfig(max_retries=3, retry_backoff_seconds=0.0)
    client = OpenMeteoClient(config=cfg, session=session)
    result = client.fetch_forecast(CITIES_BY_NAME["delhi"])

    assert session.get.call_count == 3
    assert result.endpoint_type == "forecast"
    assert result.hourly_record_count == 2
    assert result.city.city_name == "Delhi"


def test_client_fetch_forecasts_batch() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    resp1 = _mock_response(200)
    resp1.json.side_effect = None
    resp1.json.return_value = [
        _sample_open_meteo_payload(28.65, 77.23),
        _sample_open_meteo_payload(19.07, 72.88),
    ]
    resp2 = _mock_response(200, json_body=_sample_open_meteo_payload(26.91, 75.78))
    session.get.side_effect = [resp1, resp2]

    client = OpenMeteoClient(config=OpenMeteoConfig(retry_backoff_seconds=0.0), session=session)
    cities = resolve_cities(["Delhi", "Mumbai", "Jaipur"])
    results = client.fetch_forecasts_batch(cities, batch_size=2)

    assert len(results) == 3
    assert [r.city.city_name for r in results] == ["Delhi", "Mumbai", "Jaipur"]
    assert session.get.call_count == 2  # batch of 2 + single city fallback for 1 remaining


def test_client_raises_on_400_without_retry() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.return_value = _mock_response(400, text_body="Bad Request")

    cfg = OpenMeteoConfig(max_retries=3, retry_backoff_seconds=0.0)
    client = OpenMeteoClient(config=cfg, session=session)

    with pytest.raises(OpenMeteoAPIError, match="HTTP 400"):
        client.fetch_forecast(CITIES_BY_NAME["mumbai"])
    assert session.get.call_count == 1


def test_client_exhausts_retries_on_timeout() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = requests.Timeout("timed out")

    cfg = OpenMeteoConfig(max_retries=2, retry_backoff_seconds=0.0)
    client = OpenMeteoClient(config=cfg, session=session)

    with pytest.raises(OpenMeteoRetryableError, match="Exhausted 2 retries"):
        client.fetch_forecast(CITIES_BY_NAME["chennai"])
    assert session.get.call_count == 2


def test_client_fetch_historical_validates_date_order() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    client = OpenMeteoClient(config=OpenMeteoConfig(), session=session)

    with pytest.raises(ValueError, match="start_date"):
        client.fetch_historical(CITIES_BY_NAME["delhi"], "2026-12-10", "2026-12-01")


def test_save_bronze_json_is_idempotent(tmp_path: Path) -> None:
    extraction = RawExtractionPayload(
        city=CITIES_BY_NAME["delhi"],
        endpoint_type="forecast",
        request_url="https://api.open-meteo.com/v1/forecast",
        payload=_sample_open_meteo_payload(),
        extracted_at=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc),
    )

    path1, hash1, written1 = save_bronze_json(extraction, run_id="run_1", bronze_dir=tmp_path)
    path2, hash2, written2 = save_bronze_json(extraction, run_id="run_2", bronze_dir=tmp_path)

    assert written1 is True
    assert written2 is False
    assert path1 == path2
    assert hash1 == hash2
    stored = json.loads(path1.read_text(encoding="utf-8"))
    assert stored["payload"] == extraction.payload
    assert stored["city_name"] == "Delhi"


def test_extract_weather_data_orchestration_mocked(tmp_path: Path) -> None:
    mock_client = MagicMock(spec=OpenMeteoClient)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    def _fake_forecast(city):
        return RawExtractionPayload(
            city=city,
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast",
            payload=_sample_open_meteo_payload(city.latitude, city.longitude),
            extracted_at=now,
        )

    def _fake_archive(city, start_date, end_date):
        return RawExtractionPayload(
            city=city,
            endpoint_type="archive",
            request_url="https://archive-api.open-meteo.com/v1/archive",
            payload=_sample_open_meteo_payload(city.latitude, city.longitude),
            extracted_at=now,
        )

    mock_client.fetch_forecast.side_effect = _fake_forecast
    mock_client.fetch_historical.side_effect = _fake_archive

    summary1 = extract_weather_data(
        mode="both",
        cities=["Delhi", "Mumbai"],
        start_date="2026-12-01",
        end_date="2026-12-03",
        run_id="mock_run_1",
        bronze_dir=tmp_path,
        client=mock_client,
        write_to_db=False,
    )
    assert len(summary1.results) == 4
    assert summary1.total_hourly_records == 8
    assert summary1.files_written_count == 4

    summary2 = extract_weather_data(
        mode="both",
        cities=["Delhi", "Mumbai"],
        start_date="2026-12-01",
        end_date="2026-12-03",
        run_id="mock_run_2",
        bronze_dir=tmp_path,
        client=mock_client,
        write_to_db=False,
    )
    assert summary2.files_written_count == 0


def test_extract_weather_data_raises_on_partial_failure(tmp_path: Path) -> None:
    mock_client = MagicMock(spec=OpenMeteoClient)
    mock_client.fetch_forecast.side_effect = [
        RawExtractionPayload(
            city=CITIES_BY_NAME["delhi"],
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast",
            payload=_sample_open_meteo_payload(),
            extracted_at=datetime.now(timezone.utc),
        ),
        OpenMeteoAPIError("Simulated API error"),
    ]

    with pytest.raises(ExtractionError, match="Mumbai:forecast"):
        extract_weather_data(
            mode="forecast",
            cities=["Delhi", "Mumbai"],
            run_id="mock_fail_run",
            bronze_dir=tmp_path,
            client=mock_client,
            write_to_db=False,
        )


# ==============================================================================
# INTEGRATION TESTS (Live Open-Meteo API + Live PostgreSQL)
# ==============================================================================


@pytest.mark.integration
def test_live_open_meteo_ingestion_and_db_idempotency(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = "pytest_phase3_live_ingest"
    try:
        summary = extract_weather_data(
            mode="forecast",
            cities=["Delhi", "Mumbai"],
            run_id=test_run_id,
            bronze_dir=tmp_path,
            engine=engine,
            write_to_disk=True,
            write_to_db=True,
            log_execution=True,
        )

        assert len(summary.results) == 2
        assert summary.total_hourly_records > 0
        assert all(r.raw_id is not None for r in summary.results)
        assert all(r.file_path is not None and r.file_path.exists() for r in summary.results)

        # Verify idempotency when persisting the exact same live payload a second time
        delhi_file = next(r.file_path for r in summary.results if r.city_name == "Delhi")
        stored_envelope = json.loads(delhi_file.read_text(encoding="utf-8"))
        replay_extraction = RawExtractionPayload(
            city=CITIES_BY_NAME["delhi"],
            endpoint_type="forecast",
            request_url=stored_envelope["request_url"],
            payload=stored_envelope["payload"],
            extracted_at=datetime.now(timezone.utc),
        )
        replay_id, inserted = save_bronze_db(
            extraction=replay_extraction,
            run_id=f"{test_run_id}_replay",
            payload_hash=compute_payload_hash(stored_envelope["payload"]),
            engine=engine,
        )
        assert inserted is False
        assert replay_id == next(r.raw_id for r in summary.results if r.city_name == "Delhi")

        with engine.connect() as conn:
            log_status = conn.execute(
                text(
                    "SELECT status FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"
                ),
                {"run_id": test_run_id},
            ).scalar_one()
        assert log_status == "SUCCESS"
    finally:
        with get_connection(engine=engine) as conn:
            conn.execute(
                text("DELETE FROM bronze.raw_weather_data WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
        reset_engine()
