"""AWS S3 Data Lake storage client supporting Raw, Processed, and Analytics layers."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from tenacity import (
    RetryCallState,
    RetryError,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
)

from ingestion.api_client import RawExtractionPayload
from ingestion.config import CityLocation, S3DataLakeConfig
from ingestion.exceptions import S3ConnectionError, S3UploadValidationError
from ingestion.logging_config import log_structured_event

logger = logging.getLogger(__name__)

DataLakeLayer = Literal["raw", "processed", "analytics"]

_RETRYABLE_S3_ERROR_CODES = frozenset(
    {
        "InternalError",
        "RequestTimeout",
        "RequestTimeoutException",
        "ServiceUnavailable",
        "SlowDown",
        "Throttling",
        "ThrottlingException",
    }
)


@dataclass(frozen=True)
class DataLakeUploadResult:
    """Structured outcome returned after storing an artifact in the Data Lake."""

    layer: DataLakeLayer
    bucket: str
    s3_key: str
    s3_uri: str | None
    uploaded_to_s3: bool
    used_local_fallback: bool
    local_path: Path | None
    content_sha256: str
    content_md5_hex: str
    size_bytes: int
    ingested_at: datetime
    etag: str | None = None
    error_message: str | None = None


class _RetryableS3Failure(S3ConnectionError):
    """Internal marker wrapping transient Boto3 connection or 5xx/429 errors."""


def compute_content_checksums(data: bytes) -> tuple[str, str, str]:
    """Return (sha256_hex, md5_hex, content_md5_base64) for upload integrity checks."""
    sha256_hex = hashlib.sha256(data).hexdigest()
    md5_digest = hashlib.md5(data).digest()
    md5_hex = md5_digest.hex()
    md5_b64 = base64.b64encode(md5_digest).decode("ascii")
    return sha256_hex, md5_hex, md5_b64


def normalize_location_slug(city: CityLocation | str) -> str:
    """Produce a filesystem- and Hive-partition-safe lowercase city slug."""
    if isinstance(city, CityLocation):
        return city.slug
    return (
        city.strip()
        .lower()
        .replace(" ", "_")
        .replace("(", "")
        .replace(")", "")
    )


class S3DataLakeStorage:
    """Resilient Boto3 S3 storage backend with partitioned keys, validation, and local fallback."""

    def __init__(
        self,
        config: S3DataLakeConfig | None = None,
        s3_client: Any | None = None,
    ) -> None:
        self.config = config or S3DataLakeConfig.from_env()
        self._s3_client = s3_client

    def _get_client(self) -> Any:
        """Lazily build and reuse a Boto3 S3 client resolving IAM/env credentials."""
        if self._s3_client is not None:
            return self._s3_client

        try:
            import boto3
            from botocore.config import Config as BotoConfig
        except ImportError as exc:
            raise S3ConnectionError(
                "boto3 is not installed; run `pip install -r requirements.txt` to enable S3."
            ) from exc

        s3_addressing = (
            {"addressing_style": "path"}
            if (self.config.use_path_style or self.config.endpoint_url)
            else {}
        )
        boto_cfg = BotoConfig(
            region_name=self.config.region_name,
            connect_timeout=self.config.timeout_seconds,
            read_timeout=self.config.timeout_seconds,
            retries={"max_attempts": 1, "mode": "standard"},
            s3=s3_addressing or None,
        )
        session = boto3.session.Session(region_name=self.config.region_name)
        client_kwargs: dict[str, Any] = {"config": boto_cfg}
        if self.config.endpoint_url:
            client_kwargs["endpoint_url"] = self.config.endpoint_url
        self._s3_client = session.client("s3", **client_kwargs)
        return self._s3_client

    # ------------------------------------------------------------------
    # Partitioned Key Builders (Hive-style partitions)
    # ------------------------------------------------------------------

    def build_raw_key(
        self,
        city: CityLocation | str,
        partition_dt: datetime,
        *,
        endpoint_type: str = "forecast",
        filename: str | None = None,
    ) -> str:
        """Build partitioned Raw S3 key: raw/weather/year=YYYY/month=MM/day=DD/location=.../weather_data.json."""
        utc_dt = (
            partition_dt.astimezone(timezone.utc)
            if partition_dt.tzinfo is not None
            else partition_dt.replace(tzinfo=timezone.utc)
        )
        slug = normalize_location_slug(city)
        resolved_filename = filename or (
            self.config.raw_filename
            if endpoint_type == "forecast"
            else "weather_data_archive.json"
        )
        return (
            f"{self.config.raw_prefix}/"
            f"year={utc_dt.year:04d}/"
            f"month={utc_dt.month:02d}/"
            f"day={utc_dt.day:02d}/"
            f"location={slug}/"
            f"{resolved_filename}"
        )

    def build_processed_key(
        self,
        run_id: str,
        partition_dt: datetime,
        *,
        filename: str = "weather_silver.parquet",
    ) -> str:
        """Build partitioned Processed S3 key for cleaned Silver datasets."""
        utc_dt = (
            partition_dt.astimezone(timezone.utc)
            if partition_dt.tzinfo is not None
            else partition_dt.replace(tzinfo=timezone.utc)
        )
        return (
            f"{self.config.processed_prefix}/"
            f"year={utc_dt.year:04d}/"
            f"month={utc_dt.month:02d}/"
            f"day={utc_dt.day:02d}/"
            f"run_id={run_id}/"
            f"{filename}"
        )

    def build_analytics_key(
        self,
        dataset_name: str,
        partition_dt: datetime,
    ) -> str:
        """Build partitioned Analytics S3 key for aggregated Gold datasets."""
        utc_dt = (
            partition_dt.astimezone(timezone.utc)
            if partition_dt.tzinfo is not None
            else partition_dt.replace(tzinfo=timezone.utc)
        )
        return (
            f"{self.config.analytics_prefix}/"
            f"year={utc_dt.year:04d}/"
            f"month={utc_dt.month:02d}/"
            f"day={utc_dt.day:02d}/"
            f"{dataset_name}"
        )

    # ------------------------------------------------------------------
    # Retry, Connection Error Classification & Upload Validation
    # ------------------------------------------------------------------

    def _compute_wait_seconds(self, retry_state: RetryCallState) -> float:
        base = self.config.retry_backoff_seconds
        if base <= 0.0:
            return 0.0
        attempt_num = max(1, retry_state.attempt_number)
        return min(self.config.retry_max_backoff_seconds, base * (2 ** (attempt_num - 1)))

    @staticmethod
    def _classify_boto_error(exc: Exception, operation: str, s3_key: str) -> S3ConnectionError:
        """Translate Boto3/Botocore errors into retryable vs non-retryable S3ConnectionError."""
        exc_name = type(exc).__name__
        transient_names = {
            "EndpointConnectionError",
            "ConnectTimeoutError",
            "ReadTimeoutError",
            "ConnectionClosedError",
        }
        if exc_name in transient_names or isinstance(exc, (TimeoutError, ConnectionError, OSError)):
            return _RetryableS3Failure(
                f"Transient S3 network/timeout failure during {operation} for '{s3_key}': {exc}"
            )

        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            err_meta = response.get("Error") or {}
            http_meta = response.get("ResponseMetadata") or {}
            code = str(err_meta.get("Code", ""))
            status = int(http_meta.get("HTTPStatusCode") or 0)
            if status == 429 or status >= 500 or code in _RETRYABLE_S3_ERROR_CODES:
                return _RetryableS3Failure(
                    f"Retryable S3 service error ({code or status}) during {operation} for '{s3_key}': {exc}"
                )

        if exc_name in {"NoCredentialsError", "PartialCredentialsError"}:
            return S3ConnectionError(
                f"AWS credentials unavailable during {operation} for '{s3_key}'. "
                "Configure an IAM role or standard AWS_* environment variables."
            )

        return S3ConnectionError(
            f"Non-retryable S3 failure ({exc_name}) during {operation} for '{s3_key}': {exc}"
        )

    def _put_with_retry_and_validation(
        self,
        *,
        s3_key: str,
        body_bytes: bytes,
        content_type: str,
        metadata: dict[str, str],
        layer: DataLakeLayer,
    ) -> tuple[str | None, str, str]:
        """Upload bytes to S3 with exponential backoff retries, Content-MD5, and HEAD verification."""
        sha256_hex, md5_hex, md5_b64 = compute_content_checksums(body_bytes)
        client = self._get_client()

        merged_metadata = {str(k): str(v) for k, v in metadata.items()}
        merged_metadata["payload-sha256"] = sha256_hex

        put_kwargs: dict[str, Any] = {
            "Bucket": self.config.bucket_name,
            "Key": s3_key,
            "Body": body_bytes,
            "ContentType": content_type,
            "ContentMD5": md5_b64,
            "Metadata": merged_metadata,
        }
        if self.config.server_side_encryption:
            put_kwargs["ServerSideEncryption"] = self.config.server_side_encryption

        def _before_sleep(retry_state: RetryCallState) -> None:
            wait_sec = retry_state.next_action.sleep if retry_state.next_action else 0.0
            exc = retry_state.outcome.exception() if retry_state.outcome else None
            log_structured_event(
                logger,
                logging.WARNING,
                "s3_upload_retry_scheduled",
                f"Retrying S3 {layer} upload for '{s3_key}': {exc}",
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                attempt=retry_state.attempt_number,
                max_retries=self.config.max_retries,
                backoff_seconds=round(wait_sec, 3),
            )

        retrying = Retrying(
            stop=stop_after_attempt(self.config.max_retries),
            retry=retry_if_exception_type(_RetryableS3Failure),
            wait=self._compute_wait_seconds,
            before_sleep=_before_sleep,
            sleep=time.sleep,
            reraise=False,
        )

        put_resp: dict[str, Any] = {}
        try:
            for attempt in retrying:
                with attempt:
                    try:
                        put_resp = client.put_object(**put_kwargs)
                    except Exception as exc:
                        raise self._classify_boto_error(exc, "put_object", s3_key) from exc
        except RetryError as exc:
            last_exc = exc.last_attempt.exception() if exc.last_attempt else exc
            raise S3ConnectionError(
                f"Exhausted {self.config.max_retries} S3 retries uploading '{s3_key}': {last_exc}"
            ) from last_exc

        raw_etag = put_resp.get("ETag")
        etag = str(raw_etag).strip('"').lower() if raw_etag else None

        if self.config.validate_upload:
            if (
                etag is not None
                and "-" not in etag
                and self.config.server_side_encryption != "aws:kms"
                and etag != md5_hex
            ):
                raise S3UploadValidationError(
                    f"S3 ETag mismatch for '{s3_key}': expected MD5 {md5_hex}, got {etag}."
                )

            try:
                head_resp = client.head_object(Bucket=self.config.bucket_name, Key=s3_key)
            except Exception as exc:
                classified = self._classify_boto_error(exc, "head_object", s3_key)
                raise S3UploadValidationError(
                    f"Post-upload HEAD validation failed for '{s3_key}': {classified}"
                ) from exc

            remote_len = head_resp.get("ContentLength")
            if remote_len is not None and int(remote_len) != len(body_bytes):
                raise S3UploadValidationError(
                    f"S3 ContentLength mismatch for '{s3_key}': "
                    f"expected {len(body_bytes)} bytes, got {remote_len}."
                )

        return etag, sha256_hex, md5_hex

    def _write_local_fallback(self, s3_key: str, body_bytes: bytes) -> Path:
        """Atomically persist partitioned Data Lake artifact locally when S3 is unavailable."""
        local_path = self.config.local_fallback_dir / Path(s3_key)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.parent / f".{local_path.name}.tmp"
        tmp_path.write_bytes(body_bytes)
        tmp_path.replace(local_path)
        return local_path

    def _upload_bytes_with_fallback(
        self,
        *,
        layer: DataLakeLayer,
        s3_key: str,
        body_bytes: bytes,
        content_type: str,
        metadata: dict[str, str],
        ingested_at: datetime,
    ) -> DataLakeUploadResult:
        """Persist bytes to S3 when enabled, falling back cleanly to local lake storage on failure."""
        sha256_hex, md5_hex, _ = compute_content_checksums(body_bytes)
        size_bytes = len(body_bytes)

        if not self.config.enabled and self._s3_client is None:
            local_path = (
                self._write_local_fallback(s3_key, body_bytes)
                if self.config.fallback_to_local
                else None
            )
            log_structured_event(
                logger,
                logging.INFO,
                "s3_disabled_local_lake_write",
                f"S3 disabled; stored {layer} artifact locally at {local_path}",
                layer=layer,
                s3_key=s3_key,
                local_path=str(local_path) if local_path else None,
            )
            return DataLakeUploadResult(
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                s3_uri=None,
                uploaded_to_s3=False,
                used_local_fallback=local_path is not None,
                local_path=local_path,
                content_sha256=sha256_hex,
                content_md5_hex=md5_hex,
                size_bytes=size_bytes,
                ingested_at=ingested_at,
            )

        try:
            etag, sha256_hex, md5_hex = self._put_with_retry_and_validation(
                s3_key=s3_key,
                body_bytes=body_bytes,
                content_type=content_type,
                metadata=metadata,
                layer=layer,
            )
            s3_uri = f"s3://{self.config.bucket_name}/{s3_key}"
            log_structured_event(
                logger,
                logging.INFO,
                "s3_upload_succeeded",
                f"Uploaded {layer} artifact to {s3_uri} ({size_bytes} bytes)",
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                etag=etag,
                size_bytes=size_bytes,
            )
            return DataLakeUploadResult(
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                s3_uri=s3_uri,
                uploaded_to_s3=True,
                used_local_fallback=False,
                local_path=None,
                content_sha256=sha256_hex,
                content_md5_hex=md5_hex,
                size_bytes=size_bytes,
                ingested_at=ingested_at,
                etag=etag,
            )
        except (S3ConnectionError, S3UploadValidationError) as exc:
            if isinstance(exc, S3UploadValidationError) or not self.config.fallback_to_local:
                raise
            local_path = self._write_local_fallback(s3_key, body_bytes)
            log_structured_event(
                logger,
                logging.WARNING,
                "s3_upload_failed_local_fallback",
                f"S3 unavailable for '{s3_key}' ({exc}); persisted locally at {local_path}",
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                local_path=str(local_path),
                error=str(exc),
            )
            return DataLakeUploadResult(
                layer=layer,
                bucket=self.config.bucket_name,
                s3_key=s3_key,
                s3_uri=None,
                uploaded_to_s3=False,
                used_local_fallback=True,
                local_path=local_path,
                content_sha256=sha256_hex,
                content_md5_hex=md5_hex,
                size_bytes=size_bytes,
                ingested_at=ingested_at,
                error_message=str(exc),
            )

    # ------------------------------------------------------------------
    # Public Data Lake Layer Operations (Raw, Processed, Analytics)
    # ------------------------------------------------------------------

    def upload_raw_weather(
        self,
        extraction: RawExtractionPayload,
        run_id: str,
        *,
        partition_dt: datetime | None = None,
        payload_hash: str | None = None,
        filename: str | None = None,
    ) -> DataLakeUploadResult:
        """Preserve an original Open-Meteo API payload in the S3 Raw Data Lake layer."""
        ingested_at = datetime.now(timezone.utc)
        resolved_partition = partition_dt or extraction.extracted_at
        raw_payload_bytes = json.dumps(
            extraction.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        digest = payload_hash or hashlib.sha256(raw_payload_bytes).hexdigest()

        s3_key = self.build_raw_key(
            extraction.city,
            resolved_partition,
            endpoint_type=extraction.endpoint_type,
            filename=filename,
        )
        envelope = {
            "run_id": run_id,
            "source_system": extraction.source_system,
            "endpoint_type": extraction.endpoint_type,
            "city_name": extraction.city.city_name,
            "state": extraction.city.state,
            "latitude": extraction.city.latitude,
            "longitude": extraction.city.longitude,
            "extracted_at": extraction.extracted_at.isoformat(),
            "ingested_at_utc": ingested_at.isoformat(),
            "request_url": extraction.request_url,
            "payload_hash": digest,
            "s3_key": s3_key,
            "payload": extraction.payload,
        }
        body_bytes = json.dumps(envelope, indent=2, ensure_ascii=False).encode("utf-8")
        metadata = {
            "run-id": run_id,
            "city": normalize_location_slug(extraction.city),
            "endpoint-type": extraction.endpoint_type,
            "ingested-at-utc": ingested_at.isoformat(),
            "raw-payload-sha256": digest,
        }
        return self._upload_bytes_with_fallback(
            layer="raw",
            s3_key=s3_key,
            body_bytes=body_bytes,
            content_type="application/json; charset=utf-8",
            metadata=metadata,
            ingested_at=ingested_at,
        )

    def upload_processed_file(
        self,
        local_file_path: Path | str,
        run_id: str,
        *,
        partition_dt: datetime | None = None,
        filename: str | None = None,
    ) -> DataLakeUploadResult:
        """Upload a cleaned Silver dataset file to the S3 Processed Data Lake layer."""
        src = Path(local_file_path)
        if not src.is_file():
            raise FileNotFoundError(f"Processed dataset file not found: {src}")
        ingested_at = datetime.now(timezone.utc)
        s3_key = self.build_processed_key(
            run_id=run_id,
            partition_dt=partition_dt or ingested_at,
            filename=filename or src.name,
        )
        return self._upload_bytes_with_fallback(
            layer="processed",
            s3_key=s3_key,
            body_bytes=src.read_bytes(),
            content_type="application/octet-stream",
            metadata={"run-id": run_id, "ingested-at-utc": ingested_at.isoformat()},
            ingested_at=ingested_at,
        )

    def upload_analytics_file(
        self,
        local_file_path: Path | str,
        *,
        dataset_name: str | None = None,
        partition_dt: datetime | None = None,
    ) -> DataLakeUploadResult:
        """Upload an aggregated Gold dataset file to the S3 Analytics Data Lake layer."""
        src = Path(local_file_path)
        if not src.is_file():
            raise FileNotFoundError(f"Analytics dataset file not found: {src}")
        ingested_at = datetime.now(timezone.utc)
        s3_key = self.build_analytics_key(
            dataset_name=dataset_name or src.name,
            partition_dt=partition_dt or ingested_at,
        )
        return self._upload_bytes_with_fallback(
            layer="analytics",
            s3_key=s3_key,
            body_bytes=src.read_bytes(),
            content_type=(
                "application/json; charset=utf-8"
                if src.suffix.lower() == ".json"
                else "application/octet-stream"
            ),
            metadata={"ingested-at-utc": ingested_at.isoformat()},
            ingested_at=ingested_at,
        )

    def ensure_bucket_exists(self) -> bool:
        """Create the configured S3 bucket if missing (primarily for LocalStack/setup)."""
        client = self._get_client()
        try:
            client.head_bucket(Bucket=self.config.bucket_name)
            return False
        except Exception:
            create_kwargs: dict[str, Any] = {"Bucket": self.config.bucket_name}
            if self.config.region_name != "us-east-1":
                create_kwargs["CreateBucketConfiguration"] = {
                    "LocationConstraint": self.config.region_name
                }
            client.create_bucket(**create_kwargs)
            return True
