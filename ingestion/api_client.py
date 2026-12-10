"""Centralized Open-Meteo API configuration and resilient HTTP client."""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Literal

import requests
from dotenv import load_dotenv
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)
load_dotenv(override=False)

SOURCE_SYSTEM = "open-meteo"

HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)


@dataclass(frozen=True)
class CityLocation:
    """Canonical tracked city coordinates and metadata."""

    city_name: str
    latitude: float
    longitude: float
    state: str
    country: str = "India"
    timezone: str = "Asia/Kolkata"
    is_capital: bool = False

    @property
    def slug(self) -> str:
        """Filesystem-safe lowercase identifier."""
        return (
            self.city_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("(", "")
            .replace(")", "")
        )


CITY_CATALOG_PATH = Path(__file__).resolve().parent / "cities_catalog.json"


def _load_tracked_cities() -> tuple[CityLocation, ...]:
    if not CITY_CATALOG_PATH.is_file():
        raise FileNotFoundError(f"City catalog not found: {CITY_CATALOG_PATH}")
    raw_items = json.loads(CITY_CATALOG_PATH.read_text(encoding="utf-8"))
    return tuple(
        CityLocation(
            city_name=item["city_name"],
            latitude=float(item["latitude"]),
            longitude=float(item["longitude"]),
            state=item["state"],
            country=item.get("country", "India"),
            timezone=item.get("timezone", "Asia/Kolkata"),
            is_capital=bool(item.get("is_capital", False)),
        )
        for item in raw_items
    )


TRACKED_CITIES: tuple[CityLocation, ...] = _load_tracked_cities()

CITIES_BY_NAME: dict[str, CityLocation] = {
    city.city_name.lower(): city for city in TRACKED_CITIES
}
if "bengaluru" in CITIES_BY_NAME:
    CITIES_BY_NAME["bangalore"] = CITIES_BY_NAME["bengaluru"]


class OpenMeteoAPIError(Exception):
    """Non-retryable Open-Meteo API or payload error."""


class OpenMeteoRetryableError(OpenMeteoAPIError):
    """Transient network, timeout, rate-limit, or 5xx API error eligible for retry."""


class OpenMeteoConfig(BaseModel):
    """Centralized Open-Meteo API configuration loaded from environment variables."""

    forecast_url: str = Field(default="https://api.open-meteo.com/v1/forecast", min_length=1)
    archive_url: str = Field(default="https://archive-api.open-meteo.com/v1/archive", min_length=1)
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    max_retries: int = Field(default=3, ge=1, le=10)
    retry_backoff_seconds: float = Field(default=1.5, ge=0.0, le=60.0)
    forecast_days: int = Field(default=7, ge=1, le=16)
    past_days: int = Field(default=2, ge=0, le=92)
    api_timezone: str = Field(default="UTC", min_length=1)

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> OpenMeteoConfig:
        """Load API settings from environment variables or an optional .env file."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=True)

        return cls(
            forecast_url=os.getenv(
                "OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast"
            ).strip(),
            archive_url=os.getenv(
                "OPEN_METEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive"
            ).strip(),
            timeout_seconds=int(os.getenv("OPEN_METEO_TIMEOUT_SECONDS", "30").strip()),
            max_retries=int(os.getenv("OPEN_METEO_MAX_RETRIES", "3").strip()),
            retry_backoff_seconds=float(
                os.getenv("OPEN_METEO_RETRY_BACKOFF_SECONDS", "1.5").strip()
            ),
            forecast_days=int(os.getenv("WEATHER_FORECAST_DAYS", "7").strip()),
            past_days=int(os.getenv("WEATHER_PAST_DAYS", "2").strip()),
        )


@dataclass(frozen=True)
class RawExtractionPayload:
    """Immutable container representing a single raw API response."""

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


class OpenMeteoClient:
    """Resilient Open-Meteo HTTP client supporting forecast and historical endpoints."""

    def __init__(
        self,
        config: OpenMeteoConfig | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.config = config or OpenMeteoConfig.from_env()
        self._owns_session = session is None
        self.session = session or requests.Session()
        self.session.headers.setdefault("Accept", "application/json")
        self.session.headers.setdefault("User-Agent", "DATAFLOW-WeatherPlatform/1.0")

    def close(self) -> None:
        """Close the underlying HTTP session if owned by this client."""
        if self._owns_session:
            self.session.close()

    def __enter__(self) -> OpenMeteoClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_forecast(
        self,
        city: CityLocation,
        forecast_days: int | None = None,
        past_days: int | None = None,
    ) -> RawExtractionPayload:
        """Fetch hourly forecast (plus recent past days) weather data for a city."""
        params: dict[str, Any] = {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "hourly": ",".join(HOURLY_VARIABLES),
            "forecast_days": self.config.forecast_days if forecast_days is None else forecast_days,
            "past_days": self.config.past_days if past_days is None else past_days,
            "timezone": self.config.api_timezone,
        }
        return self._execute_request(
            city=city,
            endpoint_type="forecast",
            base_url=self.config.forecast_url,
            params=params,
        )

    def _fetch_batch_endpoint(
        self,
        cities: list[CityLocation] | tuple[CityLocation, ...],
        endpoint_type: Literal["forecast", "archive"],
        base_url: str,
        extra_params: dict[str, Any],
        batch_size: int = 40,
    ) -> list[RawExtractionPayload]:
        """Shared multi-coordinate batch fetcher for forecast and archive endpoints."""
        if not cities:
            return []

        results: list[RawExtractionPayload] = []
        for start_idx in range(0, len(cities), batch_size):
            chunk = list(cities[start_idx : start_idx + batch_size])
            if len(chunk) == 1:
                if endpoint_type == "forecast":
                    results.append(
                        self.fetch_forecast(
                            chunk[0],
                            forecast_days=extra_params.get("forecast_days"),
                            past_days=extra_params.get("past_days"),
                        )
                    )
                else:
                    results.append(
                        self.fetch_historical(
                            chunk[0],
                            start_date=extra_params["start_date"],
                            end_date=extra_params["end_date"],
                        )
                    )
                continue

            params: dict[str, Any] = {
                "latitude": ",".join(f"{c.latitude:.4f}" for c in chunk),
                "longitude": ",".join(f"{c.longitude:.4f}" for c in chunk),
                "hourly": ",".join(HOURLY_VARIABLES),
                "timezone": self.config.api_timezone,
                **extra_params,
            }
            payloads, request_url = self._execute_batch_request(
                chunk=chunk,
                base_url=base_url,
                params=params,
            )
            extracted_at = datetime.now(timezone.utc)
            for city, payload in zip(chunk, payloads):
                results.append(
                    RawExtractionPayload(
                        city=city,
                        endpoint_type=endpoint_type,
                        request_url=request_url,
                        payload=payload,
                        extracted_at=extracted_at,
                    )
                )

        return results

    def fetch_forecasts_batch(
        self,
        cities: list[CityLocation] | tuple[CityLocation, ...],
        batch_size: int = 40,
        forecast_days: int | None = None,
        past_days: int | None = None,
    ) -> list[RawExtractionPayload]:
        """Fetch hourly forecast data for many cities using Open-Meteo multi-coordinate batching."""
        return self._fetch_batch_endpoint(
            cities=cities,
            endpoint_type="forecast",
            base_url=self.config.forecast_url,
            extra_params={
                "forecast_days": self.config.forecast_days if forecast_days is None else forecast_days,
                "past_days": self.config.past_days if past_days is None else past_days,
            },
            batch_size=batch_size,
        )

    def fetch_historical_batch(
        self,
        cities: list[CityLocation] | tuple[CityLocation, ...],
        start_date: date | str,
        end_date: date | str,
        batch_size: int = 40,
    ) -> list[RawExtractionPayload]:
        """Fetch historical archive data for many cities using multi-coordinate batching."""
        start_str = start_date.isoformat() if isinstance(start_date, date) else str(start_date)
        end_str = end_date.isoformat() if isinstance(end_date, date) else str(end_date)
        if date.fromisoformat(start_str) > date.fromisoformat(end_str):
            raise ValueError(f"start_date ({start_str}) must not be after end_date ({end_str}).")
        return self._fetch_batch_endpoint(
            cities=cities,
            endpoint_type="archive",
            base_url=self.config.archive_url,
            extra_params={"start_date": start_str, "end_date": end_str},
            batch_size=batch_size,
        )

    def fetch_historical(
        self,
        city: CityLocation,
        start_date: date | str,
        end_date: date | str,
    ) -> RawExtractionPayload:
        """Fetch historical archive hourly weather data for a city and date range."""
        start_str = start_date.isoformat() if isinstance(start_date, date) else str(start_date)
        end_str = end_date.isoformat() if isinstance(end_date, date) else str(end_date)

        if date.fromisoformat(start_str) > date.fromisoformat(end_str):
            raise ValueError(f"start_date ({start_str}) must not be after end_date ({end_str}).")

        params: dict[str, Any] = {
            "latitude": city.latitude,
            "longitude": city.longitude,
            "start_date": start_str,
            "end_date": end_str,
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": self.config.api_timezone,
        }
        return self._execute_request(
            city=city,
            endpoint_type="archive",
            base_url=self.config.archive_url,
            params=params,
        )

    def _execute_request(
        self,
        city: CityLocation,
        endpoint_type: Literal["forecast", "archive"],
        base_url: str,
        params: dict[str, Any],
    ) -> RawExtractionPayload:
        """Perform an HTTP GET with exponential backoff retries and response validation."""
        last_error: Exception | None = None

        for attempt in range(1, self.config.max_retries + 1):
            try:
                logger.info(
                    "Requesting Open-Meteo %s data for %s (attempt %d/%d)",
                    endpoint_type,
                    city.city_name,
                    attempt,
                    self.config.max_retries,
                )
                response = self.session.get(
                    base_url,
                    params=params,
                    timeout=self.config.timeout_seconds,
                )
                payload = self._parse_response(response, city.city_name)
                extracted_at = datetime.now(timezone.utc)
                return RawExtractionPayload(
                    city=city,
                    endpoint_type=endpoint_type,
                    request_url=response.url or base_url,
                    payload=payload,
                    extracted_at=extracted_at,
                )
            except OpenMeteoRetryableError as exc:
                last_error = exc
                logger.warning(
                    "Retryable Open-Meteo error for %s (%s) on attempt %d/%d: %s",
                    city.city_name,
                    endpoint_type,
                    attempt,
                    self.config.max_retries,
                    exc,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = OpenMeteoRetryableError(str(exc))
                logger.warning(
                    "Network error calling Open-Meteo for %s (%s) on attempt %d/%d: %s",
                    city.city_name,
                    endpoint_type,
                    attempt,
                    self.config.max_retries,
                    exc,
                )
            except requests.RequestException as exc:
                raise OpenMeteoAPIError(
                    f"Request failed for {city.city_name} ({endpoint_type}): {exc}"
                ) from exc

            if attempt < self.config.max_retries and self.config.retry_backoff_seconds > 0:
                sleep_seconds = self.config.retry_backoff_seconds * (2 ** (attempt - 1))
                time.sleep(sleep_seconds)

        raise OpenMeteoRetryableError(
            f"Exhausted {self.config.max_retries} retries for {city.city_name} ({endpoint_type}): {last_error}"
        ) from last_error

    def _execute_batch_request(
        self,
        chunk: list[CityLocation],
        base_url: str,
        params: dict[str, Any],
    ) -> tuple[list[dict[str, Any]], str]:
        """Perform a batched multi-coordinate HTTP GET with exponential backoff retries."""
        last_error: Exception | None = None
        label = f"batch({len(chunk)} cities: {chunk[0].city_name}..{chunk[-1].city_name})"

        for attempt in range(1, self.config.max_retries + 1):
            try:
                logger.info(
                    "Requesting Open-Meteo forecast %s (attempt %d/%d)",
                    label,
                    attempt,
                    self.config.max_retries,
                )
                response = self.session.get(
                    base_url,
                    params=params,
                    timeout=self.config.timeout_seconds,
                )
                payloads = self._parse_batch_response(response, len(chunk), label)
                return payloads, response.url or base_url
            except OpenMeteoRetryableError as exc:
                last_error = exc
                logger.warning(
                    "Retryable Open-Meteo error for %s on attempt %d/%d: %s",
                    label,
                    attempt,
                    self.config.max_retries,
                    exc,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = OpenMeteoRetryableError(str(exc))
                logger.warning(
                    "Network error calling Open-Meteo for %s on attempt %d/%d: %s",
                    label,
                    attempt,
                    self.config.max_retries,
                    exc,
                )
            except requests.RequestException as exc:
                raise OpenMeteoAPIError(f"Request failed for {label}: {exc}") from exc

            if attempt < self.config.max_retries and self.config.retry_backoff_seconds > 0:
                sleep_seconds = self.config.retry_backoff_seconds * (2 ** (attempt - 1))
                time.sleep(sleep_seconds)

        raise OpenMeteoRetryableError(
            f"Exhausted {self.config.max_retries} retries for {label}: {last_error}"
        ) from last_error

    @staticmethod
    def _parse_batch_response(
        response: requests.Response,
        expected_count: int,
        label: str,
    ) -> list[dict[str, Any]]:
        """Validate batched multi-location Open-Meteo JSON array response."""
        status = response.status_code
        if status == 429 or status >= 500:
            raise OpenMeteoRetryableError(f"HTTP {status} from Open-Meteo for {label}: {response.text[:300]}")
        if status >= 400:
            raise OpenMeteoAPIError(f"HTTP {status} client error for {label}: {response.text[:300]}")

        try:
            body = response.json()
        except ValueError as exc:
            raise OpenMeteoAPIError(f"Invalid JSON payload received for {label}: {exc}") from exc

        if isinstance(body, dict) and body.get("error"):
            raise OpenMeteoAPIError(f"Open-Meteo returned error for {label}: {body.get('reason')}")
        if not isinstance(body, list) or len(body) != expected_count:
            raise OpenMeteoAPIError(
                f"Expected list of {expected_count} responses for {label}, got {type(body).__name__}"
            )

        for idx, item in enumerate(body):
            hourly = item.get("hourly") if isinstance(item, dict) else None
            if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
                raise OpenMeteoAPIError(f"Batch item {idx} in {label} missing required 'hourly.time'.")
        return body

    @staticmethod
    def _parse_response(response: requests.Response, city_name: str) -> dict[str, Any]:
        """Validate HTTP status code and minimum required JSON schema."""
        status = response.status_code
        if status == 429 or status >= 500:
            raise OpenMeteoRetryableError(
                f"HTTP {status} from Open-Meteo for {city_name}: {response.text[:300]}"
            )
        if status >= 400:
            raise OpenMeteoAPIError(
                f"HTTP {status} client error from Open-Meteo for {city_name}: {response.text[:300]}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise OpenMeteoAPIError(
                f"Invalid JSON payload received for {city_name}: {exc}"
            ) from exc

        if not isinstance(payload, dict) or payload.get("error"):
            reason = payload.get("reason", "Unknown API error") if isinstance(payload, dict) else "Invalid structure"
            raise OpenMeteoAPIError(f"Open-Meteo returned error payload for {city_name}: {reason}")

        hourly = payload.get("hourly")
        if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
            raise OpenMeteoAPIError(
                f"Open-Meteo response for {city_name} missing required 'hourly.time' array."
            )

        return payload


def resolve_cities(city_names: list[str] | tuple[str, ...] | None = None) -> list[CityLocation]:
    """Resolve requested city names against the canonical tracked city catalog."""
    if not city_names:
        return list(TRACKED_CITIES)

    resolved: list[CityLocation] = []
    seen: set[str] = set()
    for name in city_names:
        key = name.strip().lower()
        if key not in CITIES_BY_NAME:
            supported = ", ".join(c.city_name for c in TRACKED_CITIES)
            raise ValueError(f"Unsupported city {name!r}. Supported cities: {supported}")
        if key not in seen:
            resolved.append(CITIES_BY_NAME[key])
            seen.add(key)
    return resolved
