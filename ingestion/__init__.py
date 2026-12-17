"""Bronze ingestion package for DATAFLOW."""

from ingestion.api_client import (
    CITIES_BY_NAME,
    CORE_HOURLY_VARIABLES,
    HOURLY_VARIABLES,
    SOURCE_SYSTEM,
    TRACKED_CITIES,
    CityLocation,
    OpenMeteoAPIError,
    OpenMeteoClient,
    OpenMeteoConfig,
    OpenMeteoResponseValidationError,
    OpenMeteoResponseValidator,
    OpenMeteoRetryableError,
    OpenMeteoTimeoutError,
    RawExtractionPayload,
    describe_weather_code,
    resolve_cities,
)
from ingestion.config import S3DataLakeConfig
from ingestion.exceptions import (
    DataLakeStorageError,
    ExtractionError,
    IngestionError,
    S3ConnectionError,
    S3UploadValidationError,
)
from ingestion.extract import ExtractionSummary, extract_weather_data, generate_run_id
from ingestion.logging_config import (
    JsonLogFormatter,
    StructuredTextFormatter,
    configure_logging,
    log_structured_event,
)
from ingestion.raw_storage import (
    BronzeSaveResult,
    compute_payload_hash,
    fetch_bronze_records,
    persist_bronze_record,
    save_bronze_db,
    save_bronze_json,
)
from ingestion.s3_storage import DataLakeUploadResult, S3DataLakeStorage

__all__ = [
    "BronzeSaveResult",
    "CITIES_BY_NAME",
    "CORE_HOURLY_VARIABLES",
    "CityLocation",
    "DataLakeStorageError",
    "DataLakeUploadResult",
    "ExtractionError",
    "ExtractionSummary",
    "HOURLY_VARIABLES",
    "IngestionError",
    "JsonLogFormatter",
    "OpenMeteoAPIError",
    "OpenMeteoClient",
    "OpenMeteoConfig",
    "OpenMeteoResponseValidationError",
    "OpenMeteoResponseValidator",
    "OpenMeteoRetryableError",
    "OpenMeteoTimeoutError",
    "RawExtractionPayload",
    "S3ConnectionError",
    "S3DataLakeConfig",
    "S3DataLakeStorage",
    "S3UploadValidationError",
    "SOURCE_SYSTEM",
    "StructuredTextFormatter",
    "TRACKED_CITIES",
    "compute_payload_hash",
    "configure_logging",
    "describe_weather_code",
    "extract_weather_data",
    "fetch_bronze_records",
    "generate_run_id",
    "log_structured_event",
    "persist_bronze_record",
    "resolve_cities",
    "save_bronze_db",
    "save_bronze_json",
]
