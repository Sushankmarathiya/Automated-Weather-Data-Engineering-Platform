"""Live Open-Meteo HTTP API integration tests (network-guarded)."""

from __future__ import annotations

import pytest

from ingestion.api_client import CITIES_BY_NAME, OpenMeteoClient, OpenMeteoConfig
from ingestion.exceptions import OpenMeteoRetryableError, OpenMeteoTimeoutError
from ingestion.validators import OpenMeteoResponseValidator


@pytest.mark.api
@pytest.mark.integration
def test_live_open_meteo_forecast_api_contract() -> None:
    """Fetch real hourly forecast data from Open-Meteo and validate payload schema."""
    client = OpenMeteoClient(
        OpenMeteoConfig(
            timeout_seconds=15,
            max_retries=2,
            retry_backoff_seconds=0.5,
            forecast_days=2,
            past_days=0,
        )
    )
    city = CITIES_BY_NAME["delhi"]
    try:
        extraction = client.fetch_forecast(city)
    except (OpenMeteoRetryableError, OpenMeteoTimeoutError) as exc:
        pytest.skip(f"Open-Meteo API unavailable in current network environment: {exc}")

    assert extraction.city.city_name == "Delhi"
    assert extraction.endpoint_type == "forecast"
    assert extraction.hourly_record_count >= 24

    validated = OpenMeteoResponseValidator(strict_variables=True).validate_single_payload(
        extraction.payload,
        city.city_name,
        expected_city=city,
        endpoint_type="forecast",
    )
    hourly = validated["hourly"]
    assert "temperature_2m" in hourly
    assert "relative_humidity_2m" in hourly
    assert "wind_speed_10m" in hourly
    assert len(hourly["time"]) == extraction.hourly_record_count
