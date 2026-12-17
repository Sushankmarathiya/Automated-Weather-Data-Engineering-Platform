"""Centralized Open-Meteo configuration and canonical Indian city catalog."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from dotenv import load_dotenv
from pydantic import BaseModel, Field, SecretStr, field_validator

load_dotenv(override=False)

SOURCE_SYSTEM = "open-meteo"

# Core metrics required by legacy Silver/Gold tables
CORE_HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)

# Full Open-Meteo Forecast & Archive variable set covering all weather dimensions
HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "pressure_msl",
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


def resolve_cities(city_names: list[str] | tuple[str, ...] | None = None) -> list[CityLocation]:
    """Resolve requested city names against the canonical tracked city catalog."""
    if not city_names:
        return list(TRACKED_CITIES)

    resolved: list[CityLocation] = []
    seen_canonical: set[str] = set()
    for name in city_names:
        key = name.strip().lower()
        if key not in CITIES_BY_NAME:
            supported = ", ".join(c.city_name for c in TRACKED_CITIES)
            raise ValueError(f"Unsupported city {name!r}. Supported cities: {supported}")
        canonical_city = CITIES_BY_NAME[key]
        canonical_key = canonical_city.city_name.lower()
        if canonical_key not in seen_canonical:
            resolved.append(canonical_city)
            seen_canonical.add(canonical_key)
    return resolved


def redact_url(url: str) -> str:
    """Mask sensitive query parameters (e.g. apikey, token, password) before logging."""
    sensitive = {"apikey", "api_key", "token", "access_token", "password", "secret"}
    lowered = (url or "").lower()
    if not url or not any(key in lowered for key in sensitive):
        return url
    parts = urlsplit(url)
    redacted_params = [
        (k, "***" if k.lower() in sensitive else v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
    ]
    return urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(redacted_params), parts.fragment)
    )


class OpenMeteoConfig(BaseModel):
    """Centralized Open-Meteo API configuration loaded from environment variables."""

    forecast_url: str = Field(default="https://api.open-meteo.com/v1/forecast", min_length=1)
    archive_url: str = Field(default="https://archive-api.open-meteo.com/v1/archive", min_length=1)
    api_key: SecretStr | None = Field(default=None)
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    max_retries: int = Field(default=3, ge=1, le=10)
    retry_backoff_seconds: float = Field(default=1.5, ge=0.0, le=60.0)
    retry_max_backoff_seconds: float = Field(default=30.0, ge=0.0, le=300.0)
    forecast_days: int = Field(default=7, ge=1, le=16)
    past_days: int = Field(default=2, ge=0, le=92)
    api_timezone: str = Field(default="UTC", min_length=1)
    temperature_unit: Literal["celsius", "fahrenheit"] = Field(default="celsius")
    wind_speed_unit: Literal["kmh", "ms", "mph", "kn"] = Field(default="kmh")
    precipitation_unit: Literal["mm", "inch"] = Field(default="mm")
    batch_size: int = Field(default=40, ge=1, le=100)
    hourly_variables: tuple[str, ...] = Field(default=HOURLY_VARIABLES)
    strict_response_validation: bool = Field(default=False)
    coordinate_tolerance_deg: float = Field(default=2.0, gt=0.0, le=15.0)

    @field_validator("forecast_url", "archive_url", "api_timezone")
    @classmethod
    def _strip_required_strings(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Configuration string value cannot be empty.")
        return stripped

    @field_validator("hourly_variables", mode="before")
    @classmethod
    def _parse_hourly_variables(cls, value: Any) -> tuple[str, ...]:
        if isinstance(value, str):
            items = [item.strip() for item in value.split(",") if item.strip()]
        elif isinstance(value, (list, tuple)):
            items = [str(item).strip() for item in value if str(item).strip()]
        else:
            raise ValueError("hourly_variables must be a list, tuple, or comma-separated string.")
        if not items:
            raise ValueError("hourly_variables must contain at least one Open-Meteo variable.")
        # Preserve caller order while removing duplicates
        return tuple(dict.fromkeys(items))

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> OpenMeteoConfig:
        """Load API settings from environment variables or an optional .env file."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=True)

        raw_key = os.getenv("OPEN_METEO_API_KEY", "").strip()
        raw_vars = os.getenv("OPEN_METEO_HOURLY_VARIABLES", "").strip()
        strict_raw = os.getenv("OPEN_METEO_STRICT_VALIDATION", "false").strip().lower()

        kwargs: dict[str, Any] = {
            "forecast_url": os.getenv(
                "OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast"
            ).strip(),
            "archive_url": os.getenv(
                "OPEN_METEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive"
            ).strip(),
            "api_key": SecretStr(raw_key) if raw_key else None,
            "timeout_seconds": int(os.getenv("OPEN_METEO_TIMEOUT_SECONDS", "30").strip()),
            "max_retries": int(os.getenv("OPEN_METEO_MAX_RETRIES", "3").strip()),
            "retry_backoff_seconds": float(
                os.getenv("OPEN_METEO_RETRY_BACKOFF_SECONDS", "1.5").strip()
            ),
            "retry_max_backoff_seconds": float(
                os.getenv("OPEN_METEO_RETRY_MAX_BACKOFF_SECONDS", "30.0").strip()
            ),
            "forecast_days": int(os.getenv("WEATHER_FORECAST_DAYS", "7").strip()),
            "past_days": int(os.getenv("WEATHER_PAST_DAYS", "2").strip()),
            "api_timezone": os.getenv("OPEN_METEO_TIMEZONE", "UTC").strip(),
            "temperature_unit": os.getenv("OPEN_METEO_TEMPERATURE_UNIT", "celsius").strip().lower(),
            "wind_speed_unit": os.getenv("OPEN_METEO_WIND_SPEED_UNIT", "kmh").strip().lower(),
            "precipitation_unit": os.getenv("OPEN_METEO_PRECIPITATION_UNIT", "mm").strip().lower(),
            "batch_size": int(os.getenv("OPEN_METEO_BATCH_SIZE", "40").strip()),
            "strict_response_validation": strict_raw in {"1", "true", "yes", "on"},
            "coordinate_tolerance_deg": float(
                os.getenv("OPEN_METEO_COORDINATE_TOLERANCE_DEG", "2.0").strip()
            ),
        }
        if raw_vars:
            kwargs["hourly_variables"] = raw_vars
        return cls(**kwargs)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


class S3DataLakeConfig(BaseModel):
    """Configuration for the three-layer AWS S3 Data Lake (Raw, Processed, Analytics)."""

    enabled: bool = Field(default=False)
    bucket_name: str = Field(default="dataflow-weather-lake", min_length=3, max_length=63)
    region_name: str = Field(default="ap-south-1", min_length=1)
    endpoint_url: str | None = Field(default=None)
    raw_prefix: str = Field(default="raw/weather", min_length=1)
    processed_prefix: str = Field(default="processed/weather", min_length=1)
    analytics_prefix: str = Field(default="analytics/weather", min_length=1)
    raw_filename: str = Field(default="weather_data.json", min_length=1)
    timeout_seconds: int = Field(default=15, ge=1, le=300)
    max_retries: int = Field(default=3, ge=1, le=10)
    retry_backoff_seconds: float = Field(default=1.0, ge=0.0, le=60.0)
    retry_max_backoff_seconds: float = Field(default=20.0, ge=0.0, le=300.0)
    validate_upload: bool = Field(default=True)
    fallback_to_local: bool = Field(default=True)
    local_fallback_dir: Path = Field(default=Path("data/lake"))
    use_path_style: bool = Field(default=False)
    server_side_encryption: str | None = Field(default="AES256")

    @field_validator(
        "bucket_name",
        "region_name",
        "raw_prefix",
        "processed_prefix",
        "analytics_prefix",
        "raw_filename",
    )
    @classmethod
    def _clean_s3_strings(cls, value: str) -> str:
        cleaned = value.strip().strip("/")
        if not cleaned:
            raise ValueError("S3 configuration string cannot be empty.")
        return cleaned

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> S3DataLakeConfig:
        """Load S3 Data Lake configuration from env vars (credentials resolved by Boto3/IAM)."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=True)

        endpoint = (os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL") or "").strip()
        sse_raw = os.getenv("S3_SSE_ALGORITHM", "AES256").strip()
        sse = None if sse_raw.lower() in {"", "none", "off", "false"} else sse_raw

        return cls(
            enabled=_env_bool("S3_ENABLED", False),
            bucket_name=os.getenv("S3_BUCKET_NAME", "dataflow-weather-lake"),
            region_name=(
                os.getenv("AWS_REGION")
                or os.getenv("AWS_DEFAULT_REGION")
                or "ap-south-1"
            ),
            endpoint_url=endpoint or None,
            raw_prefix=os.getenv("S3_RAW_PREFIX", "raw/weather"),
            processed_prefix=os.getenv("S3_PROCESSED_PREFIX", "processed/weather"),
            analytics_prefix=os.getenv("S3_ANALYTICS_PREFIX", "analytics/weather"),
            raw_filename=os.getenv("S3_RAW_FILENAME", "weather_data.json"),
            timeout_seconds=int(os.getenv("S3_TIMEOUT_SECONDS", "15").strip()),
            max_retries=int(os.getenv("S3_MAX_RETRIES", "3").strip()),
            retry_backoff_seconds=float(os.getenv("S3_RETRY_BACKOFF_SECONDS", "1.0").strip()),
            retry_max_backoff_seconds=float(
                os.getenv("S3_RETRY_MAX_BACKOFF_SECONDS", "20.0").strip()
            ),
            validate_upload=_env_bool("S3_VALIDATE_UPLOAD", True),
            fallback_to_local=_env_bool("S3_FALLBACK_TO_LOCAL", True),
            local_fallback_dir=Path(
                os.getenv("S3_LOCAL_FALLBACK_DIR", "data/lake").strip() or "data/lake"
            ),
            use_path_style=_env_bool("S3_FORCE_PATH_STYLE", bool(endpoint)),
            server_side_encryption=sse,
        )
