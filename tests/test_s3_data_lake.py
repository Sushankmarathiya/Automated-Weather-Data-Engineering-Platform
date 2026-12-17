"""Unit and LocalStack integration tests for the DATAFLOW AWS S3 Data Lake."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from ingestion.api_client import CITIES_BY_NAME, RawExtractionPayload
from ingestion.config import S3DataLakeConfig
from ingestion.exceptions import S3ConnectionError, S3UploadValidationError
from ingestion.extract import extract_weather_data
from ingestion.raw_storage import persist_bronze_record
from ingestion.s3_storage import (
    S3DataLakeStorage,
    compute_content_checksums,
)


class _InMemoryS3Client:
    """Thread-unsafe lightweight mock of boto3.client('s3') for fast unit tests."""

    def __init__(
        self,
        *,
        corrupt_etag: bool = False,
        corrupt_head_length: int | None = None,
        fail_sequence: list[Exception] | None = None,
    ) -> None:
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.buckets: set[str] = set()
        self.put_calls: list[dict[str, Any]] = []
        self.head_calls: list[dict[str, str]] = []
        self.corrupt_etag = corrupt_etag
        self.corrupt_head_length = corrupt_head_length
        self._fail_sequence = list(fail_sequence or [])

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.put_calls.append(kwargs)
        if self._fail_sequence:
            raise self._fail_sequence.pop(0)

        bucket = kwargs["Bucket"]
        key = kwargs["Key"]
        body: bytes = kwargs["Body"]
        md5_hex = hashlib.md5(body).hexdigest()
        expected_b64 = base64.b64encode(hashlib.md5(body).digest()).decode("ascii")
        assert kwargs.get("ContentMD5") == expected_b64

        self.objects[(bucket, key)] = {
            "Body": body,
            "ContentType": kwargs.get("ContentType"),
            "Metadata": kwargs.get("Metadata", {}),
            "ServerSideEncryption": kwargs.get("ServerSideEncryption"),
            "ContentLength": len(body),
            "ETag": "00000000000000000000000000000000" if self.corrupt_etag else f'"{md5_hex}"',
        }
        return {"ETag": self.objects[(bucket, key)]["ETag"]}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        self.head_calls.append(kwargs)
        item = self.objects[(kwargs["Bucket"], kwargs["Key"])]
        return {
            "ContentLength": (
                self.corrupt_head_length
                if self.corrupt_head_length is not None
                else item["ContentLength"]
            ),
            "ETag": item["ETag"],
            "Metadata": item["Metadata"],
        }

    def head_bucket(self, **kwargs: Any) -> dict[str, Any]:
        if kwargs["Bucket"] not in self.buckets:
            raise _FakeClientError("NoSuchBucket", 404)
        return {}

    def create_bucket(self, **kwargs: Any) -> dict[str, Any]:
        self.buckets.add(kwargs["Bucket"])
        return {}


class _FakeClientError(Exception):
    def __init__(self, code: str, status_code: int) -> None:
        super().__init__(f"An error occurred ({code}) on HTTP {status_code}")
        self.response = {
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": status_code},
        }


class EndpointConnectionError(Exception):
    """Named identically to botocore.exceptions.EndpointConnectionError for offline tests."""


class NoCredentialsError(Exception):
    """Named identically to botocore.exceptions.NoCredentialsError for offline tests."""


def _sample_extraction(endpoint_type: str = "forecast") -> RawExtractionPayload:
    return RawExtractionPayload(
        city=CITIES_BY_NAME["delhi"],
        endpoint_type=endpoint_type,  # type: ignore[arg-type]
        request_url="https://api.open-meteo.com/v1/forecast?latitude=28.6519&longitude=77.2315",
        payload={
            "latitude": 28.6519,
            "longitude": 77.2315,
            "hourly": {
                "time": ["2026-12-15T00:00", "2026-12-15T01:00"],
                "temperature_2m": [14.2, 13.8],
                "relative_humidity_2m": [70, 72],
                "precipitation": [0.0, 0.0],
                "rain": [0.0, 0.0],
                "wind_speed_10m": [5.1, 4.9],
                "wind_direction_10m": [275, 280],
                "surface_pressure": [990.5, 990.3],
                "pressure_msl": [1016.2, 1016.0],
                "weather_code": [0, 1],
            },
        },
        extracted_at=datetime(2026, 12, 15, 6, 30, tzinfo=timezone.utc),
    )


# ==============================================================================
# UNIT TESTS (Config, Partition Keys, Validation, Retries, Local Fallback)
# ==============================================================================


def test_s3_config_from_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("S3_ENABLED", "true")
    monkeypatch.setenv("S3_BUCKET_NAME", "my-custom-weather-lake")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://localhost:4566")
    monkeypatch.setenv("S3_MAX_RETRIES", "5")
    monkeypatch.setenv("S3_VALIDATE_UPLOAD", "true")
    monkeypatch.setenv("S3_LOCAL_FALLBACK_DIR", str(tmp_path / "lake"))

    cfg = S3DataLakeConfig.from_env()
    assert cfg.enabled is True
    assert cfg.bucket_name == "my-custom-weather-lake"
    assert cfg.region_name == "us-east-1"
    assert cfg.endpoint_url == "http://localhost:4566"
    assert cfg.max_retries == 5
    assert cfg.use_path_style is True
    assert cfg.local_fallback_dir == tmp_path / "lake"


def test_partitioned_s3_keys_match_three_layer_design(tmp_path: Path) -> None:
    storage = S3DataLakeStorage(
        config=S3DataLakeConfig(bucket_name="dataflow-weather-lake", local_fallback_dir=tmp_path),
        s3_client=_InMemoryS3Client(),
    )
    dt = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)

    raw_key = storage.build_raw_key(CITIES_BY_NAME["delhi"], dt, endpoint_type="forecast")
    assert raw_key == "raw/weather/year=2026/month=12/day=15/location=delhi/weather_data.json"

    proc_key = storage.build_processed_key("run_42", dt)
    assert proc_key == "processed/weather/year=2026/month=12/day=15/run_id=run_42/weather_silver.parquet"

    analytics_key = storage.build_analytics_key("daily_city_summary.parquet", dt)
    assert analytics_key == "analytics/weather/year=2026/month=12/day=15/daily_city_summary.parquet"


def test_upload_raw_weather_preserves_payload_timestamps_and_validates(tmp_path: Path) -> None:
    mock_s3 = _InMemoryS3Client()
    cfg = S3DataLakeConfig(
        enabled=True,
        bucket_name="dataflow-weather-lake",
        retry_backoff_seconds=0.0,
        validate_upload=True,
        local_fallback_dir=tmp_path,
    )
    storage = S3DataLakeStorage(config=cfg, s3_client=mock_s3)
    extraction = _sample_extraction()

    res = storage.upload_raw_weather(extraction, run_id="run_s3_01")

    assert res.uploaded_to_s3 is True
    assert res.used_local_fallback is False
    assert res.s3_uri == (
        "s3://dataflow-weather-lake/raw/weather/year=2026/month=12/day=15/"
        "location=delhi/weather_data.json"
    )
    assert len(mock_s3.put_calls) == 1
    assert len(mock_s3.head_calls) == 1

    stored = mock_s3.objects[("dataflow-weather-lake", res.s3_key)]
    envelope = json.loads(stored["Body"].decode("utf-8"))
    assert envelope["payload"] == extraction.payload
    assert envelope["extracted_at"] == "2026-12-15T06:30:00+00:00"
    assert "ingested_at_utc" in envelope
    assert stored["Metadata"]["payload-sha256"] == compute_content_checksums(stored["Body"])[0]


def test_upload_retries_transient_s3_failures_with_backoff(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr("ingestion.s3_storage.time.sleep", lambda s: sleeps.append(s))

    mock_s3 = _InMemoryS3Client(
        fail_sequence=[
            EndpointConnectionError("Could not connect to endpoint URL"),
            _FakeClientError("ServiceUnavailable", 503),
        ]
    )
    cfg = S3DataLakeConfig(
        enabled=True,
        max_retries=3,
        retry_backoff_seconds=1.0,
        retry_max_backoff_seconds=10.0,
        local_fallback_dir=tmp_path,
    )
    storage = S3DataLakeStorage(config=cfg, s3_client=mock_s3)

    res = storage.upload_raw_weather(_sample_extraction(), run_id="retry_run")

    assert res.uploaded_to_s3 is True
    assert len(mock_s3.put_calls) == 3
    assert sleeps == [1.0, 2.0]


def test_upload_validation_catches_etag_or_length_corruption(tmp_path: Path) -> None:
    bad_etag_client = _InMemoryS3Client(corrupt_etag=True)
    cfg = S3DataLakeConfig(
        enabled=True,
        retry_backoff_seconds=0.0,
        validate_upload=True,
        fallback_to_local=True,
        local_fallback_dir=tmp_path,
    )
    with pytest.raises(S3UploadValidationError, match="ETag mismatch"):
        S3DataLakeStorage(config=cfg, s3_client=bad_etag_client).upload_raw_weather(
            _sample_extraction(), run_id="bad_etag"
        )

    bad_len_client = _InMemoryS3Client(corrupt_head_length=5)
    with pytest.raises(S3UploadValidationError, match="ContentLength mismatch"):
        S3DataLakeStorage(config=cfg, s3_client=bad_len_client).upload_raw_weather(
            _sample_extraction(), run_id="bad_len"
        )


def test_s3_connection_failure_falls_back_to_local_partitioned_storage(tmp_path: Path) -> None:
    failing_s3 = _InMemoryS3Client(
        fail_sequence=[
            EndpointConnectionError("Network unreachable"),
            EndpointConnectionError("Network unreachable"),
        ]
    )
    fallback_dir = tmp_path / "local_lake"
    cfg = S3DataLakeConfig(
        enabled=True,
        max_retries=2,
        retry_backoff_seconds=0.0,
        fallback_to_local=True,
        local_fallback_dir=fallback_dir,
    )
    storage = S3DataLakeStorage(config=cfg, s3_client=failing_s3)
    extraction = _sample_extraction()

    res = storage.upload_raw_weather(extraction, run_id="fallback_run")

    assert res.uploaded_to_s3 is False
    assert res.used_local_fallback is True
    assert res.s3_uri is None
    assert res.error_message is not None
    expected_file = (
        fallback_dir
        / "raw"
        / "weather"
        / "year=2026"
        / "month=12"
        / "day=15"
        / "location=delhi"
        / "weather_data.json"
    )
    assert res.local_path == expected_file
    assert expected_file.is_file()
    stored = json.loads(expected_file.read_text(encoding="utf-8"))
    assert stored["payload"] == extraction.payload


def test_s3_missing_credentials_falls_back_or_raises_if_strict(tmp_path: Path) -> None:
    no_creds_client = _InMemoryS3Client(fail_sequence=[NoCredentialsError("Unable to locate credentials")])
    cfg_fallback = S3DataLakeConfig(
        enabled=True,
        retry_backoff_seconds=0.0,
        fallback_to_local=True,
        local_fallback_dir=tmp_path,
    )
    res = S3DataLakeStorage(config=cfg_fallback, s3_client=no_creds_client).upload_raw_weather(
        _sample_extraction(), run_id="no_creds_fallback"
    )
    assert res.used_local_fallback is True
    assert res.local_path is not None and res.local_path.is_file()

    strict_client = _InMemoryS3Client(fail_sequence=[NoCredentialsError("Unable to locate credentials")])
    cfg_strict = S3DataLakeConfig(
        enabled=True,
        retry_backoff_seconds=0.0,
        fallback_to_local=False,
        local_fallback_dir=tmp_path,
    )
    with pytest.raises(S3ConnectionError, match="credentials"):
        S3DataLakeStorage(config=cfg_strict, s3_client=strict_client).upload_raw_weather(
            _sample_extraction(), run_id="no_creds_strict"
        )


def test_processed_and_analytics_layer_uploads(tmp_path: Path) -> None:
    mock_s3 = _InMemoryS3Client()
    storage = S3DataLakeStorage(
        config=S3DataLakeConfig(enabled=True, retry_backoff_seconds=0.0, local_fallback_dir=tmp_path),
        s3_client=mock_s3,
    )
    ts = datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)

    silver_file = tmp_path / "weather_silver.parquet"
    silver_file.write_bytes(b"PAR1MOCKSILVERDATA")
    proc_res = storage.upload_processed_file(silver_file, run_id="r_proc", partition_dt=ts)
    assert proc_res.uploaded_to_s3 is True
    assert proc_res.s3_uri == (
        "s3://dataflow-weather-lake/processed/weather/year=2026/month=12/day=15/"
        "run_id=r_proc/weather_silver.parquet"
    )

    analytics_file = tmp_path / "daily_summary.json"
    analytics_file.write_text('{"cities": 238}', encoding="utf-8")
    ana_res = storage.upload_analytics_file(analytics_file, partition_dt=ts)
    assert ana_res.uploaded_to_s3 is True
    assert ana_res.s3_uri == (
        "s3://dataflow-weather-lake/analytics/weather/year=2026/month=12/day=15/daily_summary.json"
    )


def test_pipeline_integration_with_persist_and_extract(tmp_path: Path) -> None:
    mock_s3 = _InMemoryS3Client()
    storage = S3DataLakeStorage(
        config=S3DataLakeConfig(enabled=True, retry_backoff_seconds=0.0, local_fallback_dir=tmp_path / "lake"),
        s3_client=mock_s3,
    )
    extraction = _sample_extraction()

    save_res = persist_bronze_record(
        extraction=extraction,
        run_id="bronze_s3_test",
        bronze_dir=tmp_path / "bronze",
        write_to_disk=True,
        write_to_db=False,
        s3_storage=storage,
        write_to_s3=True,
    )
    assert save_res.s3_uploaded is True
    assert save_res.s3_uri is not None
    assert save_res.file_path is not None and save_res.file_path.is_file()

    # Orchestrator integration via extract_weather_data
    from unittest.mock import MagicMock
    from ingestion.api_client import OpenMeteoClient

    mock_api = MagicMock(spec=OpenMeteoClient)
    mock_api.fetch_forecast.return_value = extraction
    summary = extract_weather_data(
        mode="forecast",
        cities=["Delhi"],
        run_id="extract_s3_run",
        bronze_dir=tmp_path / "bronze2",
        client=mock_api,
        write_to_disk=True,
        write_to_db=False,
        s3_storage=storage,
        write_to_s3=True,
    )
    assert summary.s3_uploaded_count == 1
    assert summary.lake_fallback_count == 0


# ==============================================================================
# LOCALSTACK INTEGRATION TEST (Runs only when S3_ENDPOINT_URL is reachable)
# ==============================================================================


@pytest.mark.integration
def test_localstack_s3_roundtrip(tmp_path: Path) -> None:
    endpoint = (os.getenv("S3_ENDPOINT_URL") or os.getenv("AWS_ENDPOINT_URL") or "").strip()
    if not endpoint:
        pytest.skip("S3_ENDPOINT_URL not configured; skipping LocalStack S3 integration test.")

    cfg = S3DataLakeConfig(
        enabled=True,
        bucket_name=os.getenv("S3_BUCKET_NAME", "dataflow-weather-lake-test"),
        region_name=os.getenv("AWS_REGION", "ap-south-1"),
        endpoint_url=endpoint,
        use_path_style=True,
        validate_upload=True,
        fallback_to_local=False,
        local_fallback_dir=tmp_path,
    )
    storage = S3DataLakeStorage(config=cfg)
    try:
        storage.ensure_bucket_exists()
    except Exception as exc:
        pytest.skip(f"LocalStack S3 endpoint {endpoint} not reachable: {exc}")

    res = storage.upload_raw_weather(_sample_extraction(), run_id="localstack_test")
    assert res.uploaded_to_s3 is True
    assert res.etag is not None
