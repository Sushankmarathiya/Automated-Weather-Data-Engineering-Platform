"""Typed exception hierarchy for Open-Meteo ingestion and validation."""

from __future__ import annotations

from typing import Any


class IngestionError(Exception):
    """Base exception for all DATAFLOW ingestion errors."""


class OpenMeteoAPIError(IngestionError):
    """Non-retryable Open-Meteo API, HTTP client, or payload error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        endpoint_type: str | None = None,
        city_name: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.endpoint_type = endpoint_type
        self.city_name = city_name
        self.details = details or {}


class OpenMeteoRetryableError(OpenMeteoAPIError):
    """Transient network, rate-limit (429), or server (5xx) error eligible for retry."""

    def __init__(
        self,
        message: str,
        *,
        retry_after_seconds: float | None = None,
        status_code: int | None = None,
        endpoint_type: str | None = None,
        city_name: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            endpoint_type=endpoint_type,
            city_name=city_name,
            details=details,
        )
        self.retry_after_seconds = retry_after_seconds


class OpenMeteoTimeoutError(OpenMeteoRetryableError):
    """HTTP request or read timeout calling the Open-Meteo API."""


class OpenMeteoResponseValidationError(OpenMeteoAPIError):
    """Raised when an Open-Meteo JSON response fails structural or schema validation."""


class ExtractionError(IngestionError, RuntimeError):
    """Raised when one or more extraction targets fail during orchestration."""


class DataLakeStorageError(IngestionError):
    """Base exception for AWS S3 / Data Lake persistence errors."""


class S3ConnectionError(DataLakeStorageError):
    """Raised when S3 cannot be reached due to network, timeout, or credential issues."""


class S3UploadValidationError(DataLakeStorageError):
    """Raised when post-upload ETag, Content-MD5, or object size verification fails."""
