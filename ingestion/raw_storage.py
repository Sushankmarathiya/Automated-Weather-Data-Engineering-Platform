"""Bronze layer storage handlers (filesystem JSON snapshots + PostgreSQL raw table)."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection
from ingestion.api_client import RawExtractionPayload
from ingestion.config import S3DataLakeConfig
from ingestion.s3_storage import S3DataLakeStorage

logger = logging.getLogger(__name__)
load_dotenv(override=False)

DEFAULT_BRONZE_DIR = Path("data/bronze")


@dataclass(frozen=True)
class BronzeSaveResult:
    """Result returned after persisting a raw extraction to Bronze storage."""

    city_name: str
    endpoint_type: str
    payload_hash: str
    raw_id: int | None
    db_inserted: bool
    file_path: Path | None
    file_written: bool
    record_count: int
    s3_uri: str | None = None
    s3_uploaded: bool = False
    lake_fallback_path: Path | None = None


def get_bronze_dir(bronze_dir: Path | str | None = None) -> Path:
    """Resolve the Bronze directory path from argument or DATA_BRONZE_DIR env var."""
    if bronze_dir is not None:
        return Path(bronze_dir)
    return Path(os.getenv("DATA_BRONZE_DIR", str(DEFAULT_BRONZE_DIR)).strip() or DEFAULT_BRONZE_DIR)


def compute_payload_hash(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hex digest of a JSON payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def save_bronze_json(
    extraction: RawExtractionPayload,
    run_id: str,
    bronze_dir: Path | str | None = None,
    payload_hash: str | None = None,
) -> tuple[Path, str, bool]:
    """Persist an immutable Bronze JSON file idempotently on disk."""
    digest = payload_hash or compute_payload_hash(extraction.payload)
    base_dir = get_bronze_dir(bronze_dir)
    target_dir = base_dir / extraction.endpoint_type / extraction.city.slug
    target_dir.mkdir(parents=True, exist_ok=True)

    date_part = extraction.extracted_at.strftime("%Y-%m-%d")
    filename = f"{date_part}_{digest[:12]}.json"
    file_path = target_dir / filename

    if file_path.exists():
        logger.info(
            "Bronze JSON already exists for %s (%s, hash=%s); skipping file write.",
            extraction.city.city_name,
            extraction.endpoint_type,
            digest[:12],
        )
        return file_path, digest, False

    envelope = {
        "run_id": run_id,
        "source_system": extraction.source_system,
        "endpoint_type": extraction.endpoint_type,
        "city_name": extraction.city.city_name,
        "latitude": extraction.city.latitude,
        "longitude": extraction.city.longitude,
        "extracted_at": extraction.extracted_at.isoformat(),
        "request_url": extraction.request_url,
        "payload_hash": digest,
        "payload": extraction.payload,
    }

    tmp_path = target_dir / f".{filename}.tmp"
    tmp_path.write_text(json.dumps(envelope, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(file_path)

    logger.info("Saved Bronze JSON snapshot to %s", file_path)
    return file_path, digest, True


def save_bronze_db(
    extraction: RawExtractionPayload,
    run_id: str,
    payload_hash: str | None = None,
    engine: Engine | None = None,
) -> tuple[int, bool]:
    """Persist a raw API payload to bronze.raw_weather_data idempotently."""
    digest = payload_hash or compute_payload_hash(extraction.payload)
    serialized_payload = json.dumps(extraction.payload, ensure_ascii=False)

    insert_sql = text(
        """
        INSERT INTO bronze.raw_weather_data (
            run_id,
            city_name,
            source_system,
            endpoint_type,
            request_url,
            latitude,
            longitude,
            payload,
            payload_hash,
            extracted_at
        )
        VALUES (
            :run_id,
            :city_name,
            :source_system,
            :endpoint_type,
            :request_url,
            :latitude,
            :longitude,
            CAST(:payload AS JSONB),
            :payload_hash,
            :extracted_at
        )
        ON CONFLICT (city_name, endpoint_type, payload_hash) DO NOTHING
        RETURNING id
        """
    )

    lookup_sql = text(
        """
        SELECT id
        FROM bronze.raw_weather_data
        WHERE city_name = :city_name
          AND endpoint_type = :endpoint_type
          AND payload_hash = :payload_hash
        """
    )

    params = {
        "run_id": run_id,
        "city_name": extraction.city.city_name,
        "source_system": extraction.source_system,
        "endpoint_type": extraction.endpoint_type,
        "request_url": extraction.request_url,
        "latitude": extraction.city.latitude,
        "longitude": extraction.city.longitude,
        "payload": serialized_payload,
        "payload_hash": digest,
        "extracted_at": extraction.extracted_at,
    }

    with get_connection(engine=engine) as conn:
        inserted_id = conn.execute(insert_sql, params).scalar_one_or_none()
        if inserted_id is not None:
            logger.info(
                "Inserted Bronze DB record id=%d for %s (%s)",
                inserted_id,
                extraction.city.city_name,
                extraction.endpoint_type,
            )
            return int(inserted_id), True

        existing_id = conn.execute(
            lookup_sql,
            {
                "city_name": extraction.city.city_name,
                "endpoint_type": extraction.endpoint_type,
                "payload_hash": digest,
            },
        ).scalar_one()

        logger.info(
            "Deduplicated Bronze DB record id=%d for %s (%s, hash=%s)",
            existing_id,
            extraction.city.city_name,
            extraction.endpoint_type,
            digest[:12],
        )
        return int(existing_id), False


def persist_bronze_record(
    extraction: RawExtractionPayload,
    run_id: str,
    bronze_dir: Path | str | None = None,
    engine: Engine | None = None,
    write_to_disk: bool = True,
    write_to_db: bool = True,
    s3_storage: S3DataLakeStorage | None = None,
    write_to_s3: bool | None = None,
) -> BronzeSaveResult:
    """Persist a single extracted payload to Bronze disk, PostgreSQL, and S3 Data Lake."""
    digest = compute_payload_hash(extraction.payload)

    file_path: Path | None = None
    file_written = False
    if write_to_disk:
        file_path, digest, file_written = save_bronze_json(
            extraction=extraction,
            run_id=run_id,
            bronze_dir=bronze_dir,
            payload_hash=digest,
        )

    s3_uri: str | None = None
    s3_uploaded = False
    lake_fallback_path: Path | None = None
    should_use_s3 = (
        write_to_s3
        if write_to_s3 is not None
        else (s3_storage is not None or S3DataLakeConfig.from_env().enabled)
    )
    if should_use_s3:
        active_s3 = s3_storage or S3DataLakeStorage()
        lake_result = active_s3.upload_raw_weather(
            extraction=extraction,
            run_id=run_id,
            payload_hash=digest,
        )
        s3_uri = lake_result.s3_uri
        s3_uploaded = lake_result.uploaded_to_s3
        lake_fallback_path = lake_result.local_path

    raw_id: int | None = None
    db_inserted = False
    if write_to_db:
        raw_id, db_inserted = save_bronze_db(
            extraction=extraction,
            run_id=run_id,
            payload_hash=digest,
            engine=engine,
        )

    return BronzeSaveResult(
        city_name=extraction.city.city_name,
        endpoint_type=extraction.endpoint_type,
        payload_hash=digest,
        raw_id=raw_id,
        db_inserted=db_inserted,
        file_path=file_path,
        file_written=file_written,
        record_count=extraction.hourly_record_count,
        s3_uri=s3_uri,
        s3_uploaded=s3_uploaded,
        lake_fallback_path=lake_fallback_path,
    )


def fetch_bronze_records(
    run_id: str | None = None,
    endpoint_type: str | None = None,
    engine: Engine | None = None,
) -> list[dict[str, Any]]:
    """Fetch Bronze records from PostgreSQL by run_id or latest snapshot per city/endpoint."""
    with get_connection(engine=engine) as conn:
        if run_id is not None:
            query = text(
                """
                SELECT id, run_id, city_name, source_system, endpoint_type,
                       request_url, latitude, longitude, payload, payload_hash, extracted_at
                FROM bronze.raw_weather_data
                WHERE run_id = :run_id
                  AND (:endpoint_type IS NULL OR endpoint_type = :endpoint_type)
                ORDER BY id ASC
                """
            )
            rows = conn.execute(
                query, {"run_id": run_id, "endpoint_type": endpoint_type}
            ).mappings().all()
        else:
            query = text(
                """
                SELECT DISTINCT ON (city_name, endpoint_type)
                       id, run_id, city_name, source_system, endpoint_type,
                       request_url, latitude, longitude, payload, payload_hash, extracted_at
                FROM bronze.raw_weather_data
                WHERE (:endpoint_type IS NULL OR endpoint_type = :endpoint_type)
                ORDER BY city_name, endpoint_type, extracted_at DESC, id DESC
                """
            )
            rows = conn.execute(query, {"endpoint_type": endpoint_type}).mappings().all()

    return [dict(row) for row in rows]
