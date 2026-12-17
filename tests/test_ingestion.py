"""Unit and integration tests for DATAFLOW Open-Meteo ingestion modules."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests
from sqlalchemy import text

from database.connection import check_connection, get_connection, get_engine, initialize_schema, reset_engine
from ingestion.api_client import (
    CITIES_BY_NAME,
    HOURLY_VARIABLES,
    TRACKED_CITIES,
    OpenMeteoAPIError,
    OpenMeteoClient,
    OpenMeteoConfig,
    OpenMeteoResponseValidationError,
    OpenMeteoRetryableError,
    OpenMeteoTimeoutError,
    RawExtractionPayload,
    describe_weather_code,
    resolve_cities,
)
from ingestion.config import redact_url
from ingestion.extract import ExtractionError, extract_weather_data
from ingestion.logging_config import JsonLogFormatter, configure_logging, log_structured_event
from ingestion.raw_storage import compute_payload_hash, save_bronze_db, save_bronze_json
from ingestion.validators import OpenMeteoResponseValidator


def _sample_open_meteo_payload(
    lat: float = 28.6139,
    lon: float = 77.2090,
    *,
    include_extended: bool = True,
) -> dict:
    hourly: dict = {
        "time": ["2026-12-08T00:00", "2026-12-08T01:00"],
        "temperature_2m": [18.4, 17.9],
        "relative_humidity_2m": [62, 65],
        "precipitation": [0.0, 0.2],
        "wind_speed_10m": [6.4, 7.1],
        "weather_code": [1, 61],
    }
    hourly_units: dict = {
        "time": "iso8601",
        "temperature_2m": "°C",
        "relative_humidity_2m": "%",
        "precipitation": "mm",
        "wind_speed_10m": "km/h",
        "weather_code": "wmo code",
    }
    if include_extended:
        hourly.update(
            {
                "rain": [0.0, 0.2],
                "wind_direction_10m": [285, 290],
                "surface_pressure": [988.4, 988.1],
                "pressure_msl": [1014.2, 1013.9],
            }
        )
        hourly_units.update(
            {
                "rain": "mm",
                "wind_direction_10m": "°",
                "surface_pressure": "hPa",
                "pressure_msl": "hPa",
            }
        )
    return {
        "latitude": lat,
        "longitude": lon,
        "timezone": "UTC",
        "hourly_units": hourly_units,
        "hourly": hourly,
    }


def _mock_response(
    status_code: int,
    json_body: dict | list | None = None,
    text_body: str = "",
    headers: dict[str, str] | None = None,
    url: str = "https://api.open-meteo.com/v1/forecast?mock=1",
) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = url
    resp.text = text_body
    resp.headers = headers or {}
    if json_body is not None:
        resp.json.return_value = json_body
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


# ==============================================================================
# CONFIGURATION & CATALOG UNIT TESTS
# ==============================================================================


def test_open_meteo_config_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPEN_METEO_TIMEOUT_SECONDS", "45")
    monkeypatch.setenv("OPEN_METEO_MAX_RETRIES", "5")
    monkeypatch.setenv("OPEN_METEO_RETRY_BACKOFF_SECONDS", "2.0")
    monkeypatch.setenv("OPEN_METEO_RETRY_MAX_BACKOFF_SECONDS", "20.0")
    monkeypatch.setenv("WEATHER_FORECAST_DAYS", "10")
    monkeypatch.setenv("OPEN_METEO_BATCH_SIZE", "25")
    monkeypatch.setenv("OPEN_METEO_TIMEZONE", "Asia/Kolkata")
    monkeypatch.setenv("OPEN_METEO_TEMPERATURE_UNIT", "fahrenheit")
    monkeypatch.setenv("OPEN_METEO_API_KEY", "super-secret-api-key")
    monkeypatch.setenv("OPEN_METEO_HOURLY_VARIABLES", "temperature_2m, rain , weather_code, rain")
    monkeypatch.setenv("OPEN_METEO_STRICT_VALIDATION", "true")

    cfg = OpenMeteoConfig.from_env()
    assert cfg.timeout_seconds == 45
    assert cfg.max_retries == 5
    assert cfg.retry_backoff_seconds == 2.0
    assert cfg.retry_max_backoff_seconds == 20.0
    assert cfg.forecast_days == 10
    assert cfg.batch_size == 25
    assert cfg.api_timezone == "Asia/Kolkata"
    assert cfg.temperature_unit == "fahrenheit"
    assert cfg.strict_response_validation is True
    assert cfg.hourly_variables == ("temperature_2m", "rain", "weather_code")
    assert cfg.api_key is not None
    assert "super-secret-api-key" not in repr(cfg)
    assert redact_url("https://api.open-meteo.com/v1/forecast?apikey=secret123&latitude=28") == (
        "https://api.open-meteo.com/v1/forecast?apikey=%2A%2A%2A&latitude=28"
    )


def test_default_hourly_variables_cover_all_required_weather_dimensions() -> None:
    required = {
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "wind_direction_10m",
        "surface_pressure",
        "pressure_msl",
        "weather_code",
    }
    assert required.issubset(set(HOURLY_VARIABLES))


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

    subset = resolve_cities(["delhi", "Mumbai", "DELHI", "Bangalore", "bengaluru"])
    assert [c.city_name for c in subset] == ["Delhi", "Mumbai", "Bengaluru"]

    with pytest.raises(ValueError, match="Unsupported city"):
        resolve_cities(["Atlantis"])


# ==============================================================================
# RESPONSE VALIDATION & NORMALIZATION UNIT TESTS
# ==============================================================================


def test_validator_extracts_all_weather_fields_and_wmo_conditions() -> None:
    extraction = RawExtractionPayload(
        city=CITIES_BY_NAME["delhi"],
        endpoint_type="forecast",
        request_url="https://api.open-meteo.com/v1/forecast",
        payload=_sample_open_meteo_payload(),
        extracted_at=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc),
    )
    records = extraction.to_weather_records()
    assert len(records) == 2
    assert records[0]["weather_condition"] == "Mainly clear"
    assert records[1]["weather_condition"] == "Slight rain"
    assert records[1]["rain_mm"] == 0.2
    assert records[1]["wind_direction_deg"] == 290
    assert records[1]["surface_pressure_hpa"] == 988.1
    assert records[1]["pressure_msl_hpa"] == 1013.9
    assert describe_weather_code(None) == "Unknown"


def test_validator_rejects_corrupt_json_and_invalid_schemas() -> None:
    validator = OpenMeteoResponseValidator(strict_variables=False)

    # Corrupt non-JSON body
    with pytest.raises(OpenMeteoResponseValidationError, match="Invalid JSON"):
        validator.validate_single_response(_mock_response(200, json_body=None), "Delhi")

    # Malformed ISO timestamp
    bad_ts = _sample_open_meteo_payload()
    bad_ts["hourly"]["time"][0] = "not-a-timestamp"
    with pytest.raises(OpenMeteoResponseValidationError, match="Malformed ISO-8601"):
        validator.validate_single_payload(bad_ts, "Delhi")

    # Array length mismatch
    bad_len = _sample_open_meteo_payload()
    bad_len["hourly"]["rain"] = [0.0]
    with pytest.raises(OpenMeteoResponseValidationError, match="Array length mismatch"):
        validator.validate_single_payload(bad_len, "Delhi")

    # Non-numeric weather value (e.g. boolean or text)
    bad_type = _sample_open_meteo_payload()
    bad_type["hourly"]["wind_direction_10m"] = ["north", 180]
    with pytest.raises(OpenMeteoResponseValidationError, match="Non-numeric"):
        validator.validate_single_payload(bad_type, "Delhi")

    # Batch coordinate mismatch (Mumbai coords returned for Delhi)
    swapped = [_sample_open_meteo_payload(19.07, 72.88)]
    with pytest.raises(OpenMeteoResponseValidationError, match="Coordinate mismatch"):
        validator.validate_batch_response(
            _mock_response(200, json_body=swapped),
            [CITIES_BY_NAME["delhi"]],
            "batch(1)",
        )

    # Strict validation fails when requested variable is missing
    strict_validator = OpenMeteoResponseValidator(strict_variables=True)
    partial_payload = _sample_open_meteo_payload(include_extended=False)
    with pytest.raises(OpenMeteoResponseValidationError, match="missing requested variables"):
        strict_validator.validate_single_payload(partial_payload, "Delhi")


# ==============================================================================
# API CLIENT RETRY, TIMEOUT, BATCHING & SECRET REDACTION TESTS
# ==============================================================================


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


def test_client_respects_exponential_backoff_and_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr("ingestion.api_client.time.sleep", lambda s: sleeps.append(s))

    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.side_effect = [
        _mock_response(429, text_body="Too Many Requests", headers={"Retry-After": "4"}),
        _mock_response(503, text_body="Bad Gateway"),
        _mock_response(200, json_body=_sample_open_meteo_payload()),
    ]

    cfg = OpenMeteoConfig(max_retries=3, retry_backoff_seconds=1.0, retry_max_backoff_seconds=10.0)
    client = OpenMeteoClient(config=cfg, session=session)
    client.fetch_forecast(CITIES_BY_NAME["delhi"])

    # Attempt 1 waited Retry-After=4.0 (exceeds 1.0); attempt 2 waited 1.0 * 2**1 = 2.0
    assert sleeps == [4.0, 2.0]


def test_client_masks_api_key_in_saved_request_url() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.return_value = _mock_response(
        200,
        json_body=_sample_open_meteo_payload(),
        url="https://api.open-meteo.com/v1/forecast?latitude=28.65&apikey=secret_token_xyz",
    )
    cfg = OpenMeteoConfig(api_key="secret_token_xyz", retry_backoff_seconds=0.0)
    client = OpenMeteoClient(config=cfg, session=session)
    result = client.fetch_forecast(CITIES_BY_NAME["delhi"])

    assert "secret_token_xyz" not in result.request_url
    assert session.get.call_args.kwargs["params"]["apikey"] == "secret_token_xyz"


def test_client_fetch_forecasts_batch() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    resp1 = _mock_response(
        200,
        json_body=[
            _sample_open_meteo_payload(28.65, 77.23),
            _sample_open_meteo_payload(19.07, 72.88),
        ],
    )
    resp2 = _mock_response(200, json_body=_sample_open_meteo_payload(26.91, 75.78))
    session.get.side_effect = [resp1, resp2]

    client = OpenMeteoClient(config=OpenMeteoConfig(retry_backoff_seconds=0.0), session=session)
    cities = resolve_cities(["Delhi", "Mumbai", "Jaipur"])
    results = client.fetch_forecasts_batch(cities, batch_size=2)

    assert len(results) == 3
    assert [r.city.city_name for r in results] == ["Delhi", "Mumbai", "Jaipur"]
    assert session.get.call_count == 2  # batch of 2 + single city fallback for 1 remaining


def test_client_fetch_historical_batch_and_fetch_weather() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    session.get.return_value = _mock_response(
        200,
        json_body=[
            _sample_open_meteo_payload(28.65, 77.23),
            _sample_open_meteo_payload(19.07, 72.88),
        ],
    )

    client = OpenMeteoClient(config=OpenMeteoConfig(retry_backoff_seconds=0.0), session=session)
    cities = resolve_cities(["Delhi", "Mumbai"])
    results = client.fetch_weather(
        cities,
        mode="archive",
        start_date="2026-12-01",
        end_date="2026-12-03",
    )

    assert len(results) == 2
    assert all(r.endpoint_type == "archive" for r in results)
    assert session.get.call_args.kwargs["params"]["start_date"] == "2026-12-01"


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

    with pytest.raises(OpenMeteoTimeoutError, match="Exhausted 2 retries"):
        client.fetch_forecast(CITIES_BY_NAME["chennai"])
    assert issubclass(OpenMeteoTimeoutError, OpenMeteoRetryableError)
    assert session.get.call_count == 2


def test_client_fetch_historical_validates_date_order() -> None:
    session = MagicMock(spec=requests.Session)
    session.headers = {}
    client = OpenMeteoClient(config=OpenMeteoConfig(), session=session)

    with pytest.raises(ValueError, match="start_date"):
        client.fetch_historical(CITIES_BY_NAME["delhi"], "2026-12-10", "2026-12-01")


# ==============================================================================
# STRUCTURED LOGGING, BRONZE STORAGE & ORCHESTRATION UNIT TESTS
# ==============================================================================


def test_structured_logging_json_format_and_rotation(tmp_path: Path) -> None:
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    try:
        root.handlers.clear()
        configure_logging(log_dir=tmp_path, level="INFO", log_format="json")

        test_logger = logging.getLogger("test.ingestion.structured")
        log_structured_event(
            test_logger,
            logging.INFO,
            "open_meteo_test_event",
            "Fetched weather batch",
            city="Delhi",
            records=24,
        )

        rotating_handlers = [h for h in root.handlers if isinstance(h, RotatingFileHandler)]
        assert len(rotating_handlers) == 1
        rotating_handlers[0].flush()

        lines = (tmp_path / "dataflow.log").read_text(encoding="utf-8").strip().splitlines()
        parsed = json.loads(lines[-1])
        assert parsed["event"] == "open_meteo_test_event"
        assert parsed["city"] == "Delhi"
        assert parsed["records"] == 24
        assert parsed["level"] == "INFO"
        assert isinstance(JsonLogFormatter().format(logging.LogRecord("x", logging.INFO, "", 0, "ok", (), None)), str)
    finally:
        for handler in list(root.handlers):
            if handler not in old_handlers:
                handler.close()
                root.removeHandler(handler)
        root.handlers = old_handlers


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


@pytest.mark.api
@pytest.mark.integration
def test_live_open_meteo_ingestion_and_db_idempotency(tmp_path: Path) -> None:
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)

    test_run_id = "pytest_phase3_live_ingest"
    try:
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
        except (ExtractionError, OpenMeteoRetryableError, OpenMeteoTimeoutError) as exc:
            err_text = str(exc)
            if any(
                token in err_text
                for token in ("NameResolutionError", "getaddrinfo failed", "ConnectionError", "timed out")
            ):
                pytest.skip(f"Open-Meteo API unreachable in current network environment: {exc}")
            raise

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
