"""Bronze ingestion package for DATAFLOW."""

from ingestion.api_client import (
    CITIES_BY_NAME,
    HOURLY_VARIABLES,
    TRACKED_CITIES,
    CityLocation,
    OpenMeteoAPIError,
    OpenMeteoClient,
    OpenMeteoConfig,
    OpenMeteoRetryableError,
    RawExtractionPayload,
    resolve_cities,
)
from ingestion.raw_storage import (
    BronzeSaveResult,
    compute_payload_hash,
    fetch_bronze_records,
    persist_bronze_record,
    save_bronze_db,
    save_bronze_json,
)

__all__ = [
    "BronzeSaveResult",
    "CITIES_BY_NAME",
    "CityLocation",
    "HOURLY_VARIABLES",
    "OpenMeteoAPIError",
    "OpenMeteoClient",
    "OpenMeteoConfig",
    "OpenMeteoRetryableError",
    "RawExtractionPayload",
    "TRACKED_CITIES",
    "compute_payload_hash",
    "fetch_bronze_records",
    "persist_bronze_record",
    "resolve_cities",
    "save_bronze_db",
    "save_bronze_json",
]
