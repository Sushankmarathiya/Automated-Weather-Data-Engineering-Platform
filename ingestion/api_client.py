"""Resilient Open-Meteo HTTP client supporting forecast and historical weather APIs."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import requests
from tenacity import RetryError, Retrying, retry_if_exception_type, stop_after_attempt

if TYPE_CHECKING:
    from tenacity import RetryCallState

from ingestion.config import (
    CITIES_BY_NAME,
    CITY_CATALOG_PATH,
    CORE_HOURLY_VARIABLES,
    HOURLY_VARIABLES,
    SOURCE_SYSTEM,
    TRACKED_CITIES,
    CityLocation,
    OpenMeteoConfig,
    redact_url,
    resolve_cities,
)
from ingestion.exceptions import (
    OpenMeteoAPIError,
    OpenMeteoResponseValidationError,
    OpenMeteoRetryableError,
    OpenMeteoTimeoutError,
)
from ingestion.logging_config import log_structured_event
from ingestion.validators import (
    OpenMeteoResponseValidator,
    RawExtractionPayload,
    describe_weather_code,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

__all__ = [
    "CITIES_BY_NAME",
    "CITY_CATALOG_PATH",
    "CORE_HOURLY_VARIABLES",
    "CityLocation",
    "HOURLY_VARIABLES",
    "OpenMeteoAPIError",
    "OpenMeteoClient",
    "OpenMeteoConfig",
    "OpenMeteoResponseValidationError",
    "OpenMeteoResponseValidator",
    "OpenMeteoRetryableError",
    "OpenMeteoTimeoutError",
    "RawExtractionPayload",
    "SOURCE_SYSTEM",
    "TRACKED_CITIES",
    "describe_weather_code",
    "resolve_cities",
]


class OpenMeteoClient:
    """Resilient Open-Meteo HTTP client supporting single and multi-city weather ingestion."""

    def __init__(
        self,
        config: OpenMeteoConfig | None = None,
        session: requests.Session | None = None,
        validator: OpenMeteoResponseValidator | None = None,
    ) -> None:
        self.config = config or OpenMeteoConfig.from_env()
        self.validator = validator or OpenMeteoResponseValidator(
            expected_variables=self.config.hourly_variables,
            strict_variables=self.config.strict_response_validation,
            coordinate_tolerance_deg=self.config.coordinate_tolerance_deg,
        )
        self._owns_session = session is None
        self.session = session or requests.Session()
        self.session.headers.setdefault("Accept", "application/json")
        self.session.headers.setdefault("User-Agent", "DATAFLOW-WeatherPlatform/2.0")

    def close(self) -> None:
        """Close the underlying HTTP session if owned by this client."""
        if self._owns_session:
            self.session.close()

    def __enter__(self) -> OpenMeteoClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _build_common_params(self) -> dict[str, Any]:
        """Construct centralized Open-Meteo query parameters from configuration."""
        params: dict[str, Any] = {
            "hourly": ",".join(self.config.hourly_variables),
            "timezone": self.config.api_timezone,
            "temperature_unit": self.config.temperature_unit,
            "wind_speed_unit": self.config.wind_speed_unit,
            "precipitation_unit": self.config.precipitation_unit,
        }
        if self.config.api_key is not None:
            secret = self.config.api_key.get_secret_value().strip()
            if secret:
                params["apikey"] = secret
        return params

    def _compute_wait_seconds(self, retry_state: RetryCallState) -> float:
        """Compute exponential backoff delay, respecting optional HTTP Retry-After."""
        base_backoff = self.config.retry_backoff_seconds
        if base_backoff <= 0.0:
            return 0.0

        attempt_num = max(1, retry_state.attempt_number)
        exp_delay = min(
            self.config.retry_max_backoff_seconds,
            base_backoff * (2 ** (attempt_num - 1)),
        )
        outcome = retry_state.outcome
        if outcome is not None and outcome.failed:
            exc = outcome.exception()
            retry_after = getattr(exc, "retry_after_seconds", None)
            if isinstance(retry_after, (int, float)) and retry_after > exp_delay:
                return min(self.config.retry_max_backoff_seconds, float(retry_after))
        return exp_delay

    def _execute_with_retry(
        self,
        *,
        label: str,
        endpoint_type: Literal["forecast", "archive"],
        base_url: str,
        params: dict[str, Any],
        parser: Callable[[requests.Response], _T],
        city_name: str | None = None,
    ) -> tuple[_T, str, int]:
        """Execute HTTP GET with timeout handling, exponential backoff, and structured logs."""
        last_retryable: OpenMeteoRetryableError | None = None

        def _on_before_sleep(retry_state: RetryCallState) -> None:
            wait_sec = retry_state.next_action.sleep if retry_state.next_action else 0.0
            exc = retry_state.outcome.exception() if retry_state.outcome else None
            log_structured_event(
                logger,
                logging.WARNING,
                "open_meteo_retry_scheduled",
                f"Retrying Open-Meteo {endpoint_type} request for {label} after error: {exc}",
                endpoint_type=endpoint_type,
                city=city_name,
                label=label,
                attempt=retry_state.attempt_number,
                max_retries=self.config.max_retries,
                backoff_seconds=round(wait_sec, 3),
                error=str(exc),
            )

        retrying = Retrying(
            stop=stop_after_attempt(self.config.max_retries),
            retry=retry_if_exception_type(OpenMeteoRetryableError),
            wait=self._compute_wait_seconds,
            before_sleep=_on_before_sleep,
            sleep=time.sleep,
            reraise=False,
        )

        try:
            for attempt in retrying:
                attempt_num = attempt.retry_state.attempt_number
                with attempt:
                    started_perf = time.perf_counter()
                    log_structured_event(
                        logger,
                        logging.INFO,
                        "open_meteo_request_started",
                        f"Requesting Open-Meteo {endpoint_type} data for {label} "
                        f"(attempt {attempt_num}/{self.config.max_retries})",
                        endpoint_type=endpoint_type,
                        city=city_name,
                        label=label,
                        attempt=attempt_num,
                        max_retries=self.config.max_retries,
                        timeout_seconds=self.config.timeout_seconds,
                    )
                    try:
                        response = self.session.get(
                            base_url,
                            params=params,
                            timeout=self.config.timeout_seconds,
                        )
                        parsed = parser(response)
                    except requests.Timeout as exc:
                        err = OpenMeteoTimeoutError(
                            f"Request timed out after {self.config.timeout_seconds}s "
                            f"for {label} ({endpoint_type}): {exc}",
                            endpoint_type=endpoint_type,
                            city_name=city_name,
                        )
                        last_retryable = err
                        raise err from exc
                    except requests.ConnectionError as exc:
                        err = OpenMeteoRetryableError(
                            f"Connection error calling Open-Meteo for {label} ({endpoint_type}): {exc}",
                            endpoint_type=endpoint_type,
                            city_name=city_name,
                        )
                        last_retryable = err
                        raise err from exc
                    except requests.RequestException as exc:
                        raise OpenMeteoAPIError(
                            f"Request failed for {label} ({endpoint_type}): {exc}",
                            endpoint_type=endpoint_type,
                            city_name=city_name,
                        ) from exc
                    except OpenMeteoRetryableError as exc:
                        last_retryable = exc
                        raise

                    duration_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
                    safe_url = redact_url(getattr(response, "url", None) or base_url)
                    log_structured_event(
                        logger,
                        logging.INFO,
                        "open_meteo_request_succeeded",
                        f"Open-Meteo {endpoint_type} request succeeded for {label}",
                        endpoint_type=endpoint_type,
                        city=city_name,
                        label=label,
                        attempt=attempt_num,
                        status_code=response.status_code,
                        duration_ms=duration_ms,
                    )
                    return parsed, safe_url, response.status_code
        except RetryError as exc:
            terminal = exc.last_attempt.exception() if exc.last_attempt else last_retryable
            msg = (
                f"Exhausted {self.config.max_retries} retries for {label} "
                f"({endpoint_type}): {terminal}"
            )
            if isinstance(terminal, OpenMeteoTimeoutError):
                raise OpenMeteoTimeoutError(
                    msg,
                    status_code=terminal.status_code,
                    endpoint_type=endpoint_type,
                    city_name=city_name,
                ) from terminal
            raise OpenMeteoRetryableError(
                msg,
                retry_after_seconds=getattr(terminal, "retry_after_seconds", None),
                status_code=getattr(terminal, "status_code", None),
                endpoint_type=endpoint_type,
                city_name=city_name,
            ) from terminal

        raise OpenMeteoRetryableError(
            f"Exhausted {self.config.max_retries} retries for {label} ({endpoint_type}): {last_retryable}",
            endpoint_type=endpoint_type,
            city_name=city_name,
        )

    def fetch_forecast(
        self,
        city: CityLocation,
        forecast_days: int | None = None,
        past_days: int | None = None,
    ) -> RawExtractionPayload:
        """Fetch hourly forecast (plus recent past days) weather data for a single city."""
        params: dict[str, Any] = {
            **self._build_common_params(),
            "latitude": city.latitude,
            "longitude": city.longitude,
            "forecast_days": self.config.forecast_days if forecast_days is None else forecast_days,
            "past_days": self.config.past_days if past_days is None else past_days,
        }
        payload, safe_url, _ = self._execute_with_retry(
            label=city.city_name,
            endpoint_type="forecast",
            base_url=self.config.forecast_url,
            params=params,
            city_name=city.city_name,
            parser=lambda resp: self.validator.validate_single_response(
                resp,
                city.city_name,
                expected_city=city,
                expected_variables=self.config.hourly_variables,
                endpoint_type="forecast",
            ),
        )
        return RawExtractionPayload(
            city=city,
            endpoint_type="forecast",
            request_url=safe_url,
            payload=payload,
            extracted_at=datetime.now(timezone.utc),
        )

    def fetch_historical(
        self,
        city: CityLocation,
        start_date: date | str,
        end_date: date | str,
    ) -> RawExtractionPayload:
        """Fetch historical archive hourly weather data for a city and date range."""
        start_str, end_str = _validate_date_range(start_date, end_date)
        params: dict[str, Any] = {
            **self._build_common_params(),
            "latitude": city.latitude,
            "longitude": city.longitude,
            "start_date": start_str,
            "end_date": end_str,
        }
        payload, safe_url, _ = self._execute_with_retry(
            label=city.city_name,
            endpoint_type="archive",
            base_url=self.config.archive_url,
            params=params,
            city_name=city.city_name,
            parser=lambda resp: self.validator.validate_single_response(
                resp,
                city.city_name,
                expected_city=city,
                expected_variables=self.config.hourly_variables,
                endpoint_type="archive",
            ),
        )
        return RawExtractionPayload(
            city=city,
            endpoint_type="archive",
            request_url=safe_url,
            payload=payload,
            extracted_at=datetime.now(timezone.utc),
        )

    def _fetch_batch_endpoint(
        self,
        cities: list[CityLocation] | tuple[CityLocation, ...],
        endpoint_type: Literal["forecast", "archive"],
        base_url: str,
        extra_params: dict[str, Any],
        batch_size: int | None = None,
    ) -> list[RawExtractionPayload]:
        """Shared multi-coordinate batch fetcher for forecast and archive endpoints."""
        if not cities:
            return []

        effective_batch_size = batch_size or self.config.batch_size
        results: list[RawExtractionPayload] = []

        for start_idx in range(0, len(cities), effective_batch_size):
            chunk = list(cities[start_idx : start_idx + effective_batch_size])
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
                **self._build_common_params(),
                "latitude": ",".join(f"{c.latitude:.4f}" for c in chunk),
                "longitude": ",".join(f"{c.longitude:.4f}" for c in chunk),
                **extra_params,
            }
            label = f"batch({len(chunk)} cities: {chunk[0].city_name}..{chunk[-1].city_name})"
            payloads, safe_url, _ = self._execute_with_retry(
                label=label,
                endpoint_type=endpoint_type,
                base_url=base_url,
                params=params,
                parser=lambda resp, c=chunk, lbl=label: self.validator.validate_batch_response(
                    resp,
                    c,
                    lbl,
                    expected_variables=self.config.hourly_variables,
                    endpoint_type=endpoint_type,
                ),
            )
            extracted_at = datetime.now(timezone.utc)
            for city, payload in zip(chunk, payloads):
                results.append(
                    RawExtractionPayload(
                        city=city,
                        endpoint_type=endpoint_type,
                        request_url=safe_url,
                        payload=payload,
                        extracted_at=extracted_at,
                    )
                )

        return results

    def fetch_forecasts_batch(
        self,
        cities: list[CityLocation] | tuple[CityLocation, ...],
        batch_size: int | None = None,
        forecast_days: int | None = None,
        past_days: int | None = None,
    ) -> list[RawExtractionPayload]:
        """Fetch hourly forecast data for many cities using Open-Meteo batching."""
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
        batch_size: int | None = None,
    ) -> list[RawExtractionPayload]:
        """Fetch historical archive data for many cities using Open-Meteo batching."""
        start_str, end_str = _validate_date_range(start_date, end_date)
        return self._fetch_batch_endpoint(
            cities=cities,
            endpoint_type="archive",
            base_url=self.config.archive_url,
            extra_params={"start_date": start_str, "end_date": end_str},
            batch_size=batch_size,
        )

    def fetch_weather(
        self,
        cities: CityLocation | list[CityLocation] | tuple[CityLocation, ...],
        *,
        mode: Literal["forecast", "archive"] = "forecast",
        start_date: date | str | None = None,
        end_date: date | str | None = None,
        forecast_days: int | None = None,
        past_days: int | None = None,
        batch_size: int | None = None,
    ) -> list[RawExtractionPayload]:
        """Fetch forecast or historical weather for one or many locations consistently."""
        target_list = [cities] if isinstance(cities, CityLocation) else list(cities)
        if not target_list:
            return []

        if mode == "forecast":
            if len(target_list) == 1:
                return [
                    self.fetch_forecast(
                        target_list[0],
                        forecast_days=forecast_days,
                        past_days=past_days,
                    )
                ]
            return self.fetch_forecasts_batch(
                target_list,
                batch_size=batch_size,
                forecast_days=forecast_days,
                past_days=past_days,
            )

        if start_date is None or end_date is None:
            raise ValueError("start_date and end_date are required when mode='archive'.")
        if len(target_list) == 1:
            return [self.fetch_historical(target_list[0], start_date, end_date)]
        return self.fetch_historical_batch(
            target_list,
            start_date=start_date,
            end_date=end_date,
            batch_size=batch_size,
        )


def _validate_date_range(start_date: date | str, end_date: date | str) -> tuple[str, str]:
    start_str = start_date.isoformat() if isinstance(start_date, date) else str(start_date)
    end_str = end_date.isoformat() if isinstance(end_date, date) else str(end_date)
    if date.fromisoformat(start_str) > date.fromisoformat(end_str):
        raise ValueError(f"start_date ({start_str}) must not be after end_date ({end_str}).")
    return start_str, end_str
