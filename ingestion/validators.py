"""JSON response schema validation and payload normalization for Open-Meteo APIs."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import requests

from ingestion.config import CityLocation, HOURLY_VARIABLES, SOURCE_SYSTEM
from ingestion.exceptions import (
    OpenMeteoAPIError,
    OpenMeteoResponseValidationError,
    OpenMeteoRetryableError,
)
from ingestion.logging_config import log_structured_event

logger = logging.getLogger(__name__)

# Standard WMO weather interpretation codes returned by Open-Meteo `weather_code`
WMO_WEATHER_CODES: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    56: "Light freezing drizzle",
    57: "Dense freezing drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    66: "Light freezing rain",
    67: "Heavy freezing rain",
    71: "Slight snowfall",
    73: "Moderate snowfall",
    75: "Heavy snowfall",
    77: "Snow grains",
    80: "Slight rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    85: "Slight snow showers",
    86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm with slight hail",
    99: "Thunderstorm with heavy hail",
}


def describe_weather_code(code: int | float | None) -> str:
    """Translate a WMO numeric weather code into a human-readable condition label."""
    if code is None or (isinstance(code, float) and math.isnan(code)):
        return "Unknown"
    return WMO_WEATHER_CODES.get(int(code), f"Unknown ({int(code)})")


@dataclass(frozen=True)
class RawExtractionPayload:
    """Immutable container representing a single validated Open-Meteo response."""

    city: CityLocation
    endpoint_type: Literal["forecast", "archive"]
    request_url: str
    payload: dict[str, Any]
    extracted_at: datetime
    source_system: str = SOURCE_SYSTEM

    @property
    def hourly_record_count(self) -> int:
        """Return the number of hourly timestamps present in the raw payload."""
        hourly = self.payload.get("hourly")
        if isinstance(hourly, dict) and isinstance(hourly.get("time"), list):
            return len(hourly["time"])
        return 0

    def to_weather_records(self) -> list[dict[str, Any]]:
        """Extract normalized hourly records covering all collected weather dimensions."""
        hourly = self.payload.get("hourly") or {}
        times = hourly.get("time") or []
        if not isinstance(times, list) or not times:
            return []

        n = len(times)

        def _series(key: str) -> list[Any]:
            values = hourly.get(key)
            if isinstance(values, list) and len(values) == n:
                return values
            return [None] * n

        temps = _series("temperature_2m")
        humidities = _series("relative_humidity_2m")
        precipitations = _series("precipitation")
        rain = _series("rain")
        wind_speeds = _series("wind_speed_10m")
        wind_directions = _series("wind_direction_10m")
        surface_pressures = _series("surface_pressure")
        msl_pressures = _series("pressure_msl")
        weather_codes = _series("weather_code")

        records: list[dict[str, Any]] = []
        for idx in range(n):
            code = weather_codes[idx]
            records.append(
                {
                    "city_name": self.city.city_name,
                    "state": self.city.state,
                    "latitude": self.payload.get("latitude", self.city.latitude),
                    "longitude": self.payload.get("longitude", self.city.longitude),
                    "observed_at": times[idx],
                    "temperature_c": temps[idx],
                    "relative_humidity_pct": humidities[idx],
                    "precipitation_mm": precipitations[idx],
                    "rain_mm": rain[idx],
                    "wind_speed_kmh": wind_speeds[idx],
                    "wind_direction_deg": wind_directions[idx],
                    "surface_pressure_hpa": surface_pressures[idx],
                    "pressure_msl_hpa": msl_pressures[idx],
                    "weather_code": code,
                    "weather_condition": describe_weather_code(code),
                    "endpoint_type": self.endpoint_type,
                    "extracted_at": self.extracted_at.isoformat(),
                    "source_system": self.source_system,
                }
            )
        return records


class OpenMeteoResponseValidator:
    """Validate Open-Meteo HTTP status codes, JSON structure, schema, and coordinates."""

    def __init__(
        self,
        *,
        expected_variables: tuple[str, ...] = HOURLY_VARIABLES,
        strict_variables: bool = False,
        coordinate_tolerance_deg: float = 2.0,
    ) -> None:
        self.expected_variables = expected_variables
        self.strict_variables = strict_variables
        self.coordinate_tolerance_deg = coordinate_tolerance_deg

    @staticmethod
    def _parse_retry_after(response: requests.Response) -> float | None:
        headers = getattr(response, "headers", None)
        if not headers:
            return None
        raw = headers.get("Retry-After")
        if raw is None or isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
            return None
        try:
            seconds = float(raw)
            return max(0.0, seconds) if math.isfinite(seconds) else None
        except (TypeError, ValueError):
            return None

    def check_http_status(
        self,
        response: requests.Response,
        label: str,
        *,
        endpoint_type: str | None = None,
        city_name: str | None = None,
    ) -> None:
        """Classify HTTP response status into retryable vs. non-retryable API errors."""
        status = response.status_code
        if status == 429 or status >= 500:
            raise OpenMeteoRetryableError(
                f"HTTP {status} from Open-Meteo for {label}: {response.text[:300]}",
                retry_after_seconds=self._parse_retry_after(response),
                status_code=status,
                endpoint_type=endpoint_type,
                city_name=city_name,
            )
        if status >= 400:
            raise OpenMeteoAPIError(
                f"HTTP {status} client error from Open-Meteo for {label}: {response.text[:300]}",
                status_code=status,
                endpoint_type=endpoint_type,
                city_name=city_name,
            )

    @staticmethod
    def decode_json(
        response: requests.Response,
        label: str,
        *,
        endpoint_type: str | None = None,
        city_name: str | None = None,
    ) -> Any:
        """Decode HTTP body as JSON or raise OpenMeteoResponseValidationError."""
        try:
            return response.json()
        except ValueError as exc:
            raise OpenMeteoResponseValidationError(
                f"Invalid JSON payload received for {label}: {exc}",
                status_code=response.status_code,
                endpoint_type=endpoint_type,
                city_name=city_name,
            ) from exc

    @staticmethod
    def _is_valid_number_or_none(val: Any) -> bool:
        if val is None:
            return True
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return False
        return math.isfinite(float(val))

    @staticmethod
    def _validate_timestamps(times: list[Any], label: str) -> None:
        if not times:
            raise OpenMeteoResponseValidationError(
                f"Open-Meteo response for {label} returned an empty 'hourly.time' array."
            )
        for idx, ts in enumerate(times):
            if not isinstance(ts, str) or not ts.strip():
                raise OpenMeteoResponseValidationError(
                    f"Invalid timestamp at hourly.time[{idx}] for {label}: {ts!r}"
                )
            try:
                datetime.fromisoformat(ts.replace("Z", "+00:00"))
            except ValueError as exc:
                raise OpenMeteoResponseValidationError(
                    f"Malformed ISO-8601 timestamp at hourly.time[{idx}] for {label}: {ts!r}"
                ) from exc

    def validate_single_payload(
        self,
        payload: Any,
        label: str,
        *,
        expected_city: CityLocation | None = None,
        expected_variables: tuple[str, ...] | None = None,
        endpoint_type: str | None = None,
    ) -> dict[str, Any]:
        """Validate one Open-Meteo location payload object."""
        if not isinstance(payload, dict):
            raise OpenMeteoResponseValidationError(
                f"Expected JSON object for {label}, got {type(payload).__name__}.",
                endpoint_type=endpoint_type,
                city_name=expected_city.city_name if expected_city else label,
            )

        if payload.get("error"):
            reason = payload.get("reason", "Unknown API error")
            raise OpenMeteoAPIError(
                f"Open-Meteo returned error payload for {label}: {reason}",
                endpoint_type=endpoint_type,
                city_name=expected_city.city_name if expected_city else label,
                details={"reason": reason},
            )

        lat = payload.get("latitude")
        lon = payload.get("longitude")
        if lat is not None or lon is not None:
            if (
                not isinstance(lat, (int, float))
                or isinstance(lat, bool)
                or not isinstance(lon, (int, float))
                or isinstance(lon, bool)
                or not (-90.0 <= float(lat) <= 90.0)
                or not (-180.0 <= float(lon) <= 180.0)
            ):
                raise OpenMeteoResponseValidationError(
                    f"Out-of-bounds coordinates in payload for {label}: ({lat}, {lon}).",
                    endpoint_type=endpoint_type,
                    city_name=expected_city.city_name if expected_city else label,
                )
            if expected_city is not None:
                lat_delta = abs(float(lat) - expected_city.latitude)
                lon_delta = abs(float(lon) - expected_city.longitude)
                if (
                    lat_delta > self.coordinate_tolerance_deg
                    or lon_delta > self.coordinate_tolerance_deg
                ):
                    raise OpenMeteoResponseValidationError(
                        f"Coordinate mismatch for {expected_city.city_name}: expected "
                        f"({expected_city.latitude:.4f}, {expected_city.longitude:.4f}), "
                        f"got ({lat}, {lon}).",
                        endpoint_type=endpoint_type,
                        city_name=expected_city.city_name,
                    )

        hourly = payload.get("hourly")
        if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
            raise OpenMeteoResponseValidationError(
                f"Open-Meteo response for {label} missing required 'hourly.time' array.",
                endpoint_type=endpoint_type,
                city_name=expected_city.city_name if expected_city else label,
            )

        times = hourly["time"]
        self._validate_timestamps(times, label)
        expected_len = len(times)

        vars_to_check = expected_variables or self.expected_variables
        missing_vars: list[str] = []
        present_vars = 0

        for var in vars_to_check:
            if var not in hourly:
                missing_vars.append(var)
                continue
            present_vars += 1
            series = hourly[var]
            if not isinstance(series, list) or len(series) != expected_len:
                raise OpenMeteoResponseValidationError(
                    f"Array length mismatch for '{var}' in {label}: "
                    f"expected {expected_len}, got {len(series) if isinstance(series, list) else type(series).__name__}.",
                    endpoint_type=endpoint_type,
                    city_name=expected_city.city_name if expected_city else label,
                )
            if not all(self._is_valid_number_or_none(item) for item in series):
                raise OpenMeteoResponseValidationError(
                    f"Non-numeric values found in '{var}' series for {label}.",
                    endpoint_type=endpoint_type,
                    city_name=expected_city.city_name if expected_city else label,
                )

        if present_vars == 0:
            raise OpenMeteoResponseValidationError(
                f"Open-Meteo payload for {label} contains none of the requested variables.",
                endpoint_type=endpoint_type,
                city_name=expected_city.city_name if expected_city else label,
            )

        if missing_vars:
            if self.strict_variables:
                raise OpenMeteoResponseValidationError(
                    f"Open-Meteo payload for {label} missing requested variables: {missing_vars}.",
                    endpoint_type=endpoint_type,
                    city_name=expected_city.city_name if expected_city else label,
                )
            log_structured_event(
                logger,
                logging.WARNING,
                "open_meteo_partial_variables",
                f"Payload for {label} missing optional variables: {missing_vars}",
                city=expected_city.city_name if expected_city else label,
                endpoint_type=endpoint_type,
                missing_variables=missing_vars,
            )

        return payload

    def validate_single_response(
        self,
        response: requests.Response,
        city_name: str,
        *,
        expected_city: CityLocation | None = None,
        expected_variables: tuple[str, ...] | None = None,
        endpoint_type: str | None = None,
    ) -> dict[str, Any]:
        """Validate HTTP status, decode JSON, and verify single-city payload schema."""
        self.check_http_status(
            response,
            city_name,
            endpoint_type=endpoint_type,
            city_name=city_name,
        )
        body = self.decode_json(
            response,
            city_name,
            endpoint_type=endpoint_type,
            city_name=city_name,
        )
        return self.validate_single_payload(
            body,
            city_name,
            expected_city=expected_city,
            expected_variables=expected_variables,
            endpoint_type=endpoint_type,
        )

    def validate_batch_response(
        self,
        response: requests.Response,
        cities: list[CityLocation],
        label: str,
        *,
        expected_variables: tuple[str, ...] | None = None,
        endpoint_type: str | None = None,
    ) -> list[dict[str, Any]]:
        """Validate HTTP status and batched multi-location Open-Meteo JSON array response."""
        self.check_http_status(response, label, endpoint_type=endpoint_type)
        body = self.decode_json(response, label, endpoint_type=endpoint_type)

        if isinstance(body, dict) and body.get("error"):
            raise OpenMeteoAPIError(
                f"Open-Meteo returned error for {label}: {body.get('reason')}",
                endpoint_type=endpoint_type,
            )

        expected_count = len(cities)
        if not isinstance(body, list) or len(body) != expected_count:
            actual_desc = (
                f"list[{len(body)}]" if isinstance(body, list) else type(body).__name__
            )
            raise OpenMeteoResponseValidationError(
                f"Expected list of {expected_count} responses for {label}, got {actual_desc}.",
                endpoint_type=endpoint_type,
            )

        validated: list[dict[str, Any]] = []
        for idx, (city, item) in enumerate(zip(cities, body)):
            item_label = f"{label}[{idx}:{city.city_name}]"
            validated.append(
                self.validate_single_payload(
                    item,
                    item_label,
                    expected_city=city,
                    expected_variables=expected_variables,
                    endpoint_type=endpoint_type,
                )
            )
        return validated
