"""Weather data extraction orchestrator for the DATAFLOW Bronze layer."""

from __future__ import annotations

import argparse
import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection
from ingestion.api_client import (
    CityLocation,
    OpenMeteoClient,
    OpenMeteoConfig,
    RawExtractionPayload,
    resolve_cities,
)
from ingestion.config import S3DataLakeConfig
from ingestion.exceptions import ExtractionError
from ingestion.logging_config import configure_logging, log_structured_event
from ingestion.raw_storage import BronzeSaveResult, persist_bronze_record
from ingestion.s3_storage import S3DataLakeStorage

logger = logging.getLogger(__name__)
load_dotenv(override=False)

ExtractionMode = Literal["forecast", "archive", "both"]

__all__ = [
    "ExtractionError",
    "ExtractionMode",
    "ExtractionSummary",
    "configure_logging",
    "extract_weather_data",
    "generate_run_id",
]


@dataclass
class ExtractionSummary:
    """Aggregated summary of a Bronze extraction run."""

    run_id: str
    mode: ExtractionMode
    started_at: datetime
    finished_at: datetime
    results: list[BronzeSaveResult] = field(default_factory=list)
    errors: dict[str, str] = field(default_factory=dict)

    @property
    def total_hourly_records(self) -> int:
        return sum(r.record_count for r in self.results)

    @property
    def db_inserted_count(self) -> int:
        return sum(1 for r in self.results if r.db_inserted)

    @property
    def db_deduplicated_count(self) -> int:
        return sum(1 for r in self.results if r.raw_id is not None and not r.db_inserted)

    @property
    def files_written_count(self) -> int:
        return sum(1 for r in self.results if r.file_written)

    @property
    def raw_ids(self) -> list[int]:
        return [r.raw_id for r in self.results if r.raw_id is not None]

    @property
    def s3_uploaded_count(self) -> int:
        return sum(1 for r in self.results if r.s3_uploaded)

    @property
    def lake_fallback_count(self) -> int:
        return sum(1 for r in self.results if r.lake_fallback_path is not None)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "mode": self.mode,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "cities_succeeded": len(self.results),
            "total_hourly_records": self.total_hourly_records,
            "db_inserted_count": self.db_inserted_count,
            "db_deduplicated_count": self.db_deduplicated_count,
            "files_written_count": self.files_written_count,
            "s3_uploaded_count": self.s3_uploaded_count,
            "lake_fallback_count": self.lake_fallback_count,
            "raw_ids": self.raw_ids,
            "errors": self.errors,
        }


def generate_run_id(prefix: str = "manual") -> str:
    """Create a unique, sortable pipeline run identifier."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    short_uid = uuid.uuid4().hex[:8]
    return f"{prefix}_{timestamp}_{short_uid}"


def _log_execution_start(
    run_id: str,
    dag_id: str,
    task_name: str,
    started_at: datetime,
    engine: Engine | None = None,
) -> int | None:
    """Insert a STARTED row in monitoring.pipeline_execution_logs."""
    query = text(
        """
        INSERT INTO monitoring.pipeline_execution_logs (
            run_id, dag_id, task_name, status, started_at
        )
        VALUES (:run_id, :dag_id, :task_name, 'STARTED', :started_at)
        RETURNING execution_id
        """
    )
    with get_connection(engine=engine) as conn:
        exec_id = conn.execute(
            query,
            {
                "run_id": run_id,
                "dag_id": dag_id,
                "task_name": task_name,
                "started_at": started_at,
            },
        ).scalar_one()
    return int(exec_id)


def _log_execution_finish(
    execution_id: int | None,
    status: Literal["SUCCESS", "FAILED"],
    started_at: datetime,
    finished_at: datetime,
    records_extracted: int,
    records_loaded: int,
    error_message: str | None = None,
    metadata: dict[str, Any] | None = None,
    engine: Engine | None = None,
) -> None:
    """Update the pipeline_execution_logs record with completion metrics."""
    if execution_id is None:
        return
    duration = max(0.0, (finished_at - started_at).total_seconds())
    query = text(
        """
        UPDATE monitoring.pipeline_execution_logs
        SET status = :status,
            records_extracted = :records_extracted,
            records_loaded = :records_loaded,
            finished_at = :finished_at,
            duration_seconds = :duration_seconds,
            error_message = :error_message,
            metadata = CAST(:metadata AS JSONB)
        WHERE execution_id = :execution_id
        """
    )
    with get_connection(engine=engine) as conn:
        conn.execute(
            query,
            {
                "execution_id": execution_id,
                "status": status,
                "records_extracted": records_extracted,
                "records_loaded": records_loaded,
                "finished_at": finished_at,
                "duration_seconds": duration,
                "error_message": error_message,
                "metadata": json.dumps(metadata or {}),
            },
        )


def _safe_log_execution_start(
    *,
    run_id: str,
    dag_id: str,
    task_name: str,
    started_at: datetime,
    engine: Engine | None = None,
) -> int | None:
    try:
        return _log_execution_start(
            run_id=run_id,
            dag_id=dag_id,
            task_name=task_name,
            started_at=started_at,
            engine=engine,
        )
    except Exception:
        log_structured_event(
            logger,
            logging.WARNING,
            "monitoring_start_log_failed",
            "Failed to record STARTED monitoring telemetry; continuing extraction.",
            exc_info=True,
            run_id=run_id,
            task_name=task_name,
        )
        return None


def _safe_log_execution_finish(**kwargs: Any) -> None:
    try:
        _log_execution_finish(**kwargs)
    except Exception:
        log_structured_event(
            logger,
            logging.WARNING,
            "monitoring_finish_log_failed",
            "Failed to update pipeline_execution_logs; preserving original task outcome.",
            exc_info=True,
            execution_id=kwargs.get("execution_id"),
            status=kwargs.get("status"),
        )


def _resolve_archive_dates(
    start_date: date | str | None,
    end_date: date | str | None,
) -> tuple[date, date]:
    """Resolve archive date range, defaulting to a 5-day window ending 2 days ago."""
    resolved_end = (
        date.fromisoformat(end_date)
        if isinstance(end_date, str)
        else (end_date or (datetime.now(timezone.utc).date() - timedelta(days=2)))
    )
    resolved_start = (
        date.fromisoformat(start_date)
        if isinstance(start_date, str)
        else (start_date or (resolved_end - timedelta(days=5)))
    )
    if resolved_start > resolved_end:
        raise ValueError(
            f"Archive start_date ({resolved_start}) cannot be after end_date ({resolved_end})."
        )
    return resolved_start, resolved_end


def extract_weather_data(
    mode: ExtractionMode = "forecast",
    cities: list[str] | tuple[str, ...] | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    run_id: str | None = None,
    dag_id: str = "weather_data_pipeline",
    bronze_dir: Path | str | None = None,
    client: OpenMeteoClient | None = None,
    engine: Engine | None = None,
    write_to_disk: bool = True,
    write_to_db: bool = True,
    log_execution: bool = True,
    fail_on_partial_error: bool = True,
    s3_storage: S3DataLakeStorage | None = None,
    write_to_s3: bool | None = None,
) -> ExtractionSummary:
    """Extract weather payloads from Open-Meteo for tracked cities and persist to Bronze."""
    resolved_run_id = run_id or generate_run_id()
    started_at = datetime.now(timezone.utc)
    target_cities: list[CityLocation] = resolve_cities(cities)

    modes_to_run: list[Literal["forecast", "archive"]] = (
        ["forecast", "archive"] if mode == "both" else [mode]
    )

    archive_start: date | None = None
    archive_end: date | None = None
    if "archive" in modes_to_run:
        archive_start, archive_end = _resolve_archive_dates(start_date, end_date)

    execution_id: int | None = None
    if write_to_db and log_execution:
        execution_id = _safe_log_execution_start(
            run_id=resolved_run_id,
            dag_id=dag_id,
            task_name="extract_weather_data",
            started_at=started_at,
            engine=engine,
        )

    results: list[BronzeSaveResult] = []
    errors: dict[str, str] = {}

    owns_client = client is None
    active_client = client or OpenMeteoClient(config=OpenMeteoConfig.from_env())

    use_s3 = (
        write_to_s3
        if write_to_s3 is not None
        else (s3_storage is not None or S3DataLakeConfig.from_env().enabled)
    )
    active_s3 = (s3_storage or S3DataLakeStorage()) if use_s3 else None

    try:
        for endpoint in modes_to_run:
            completed_cities: set[str] = set()
            supports_batch = (
                len(target_cities) > 6
                and (
                    (
                        endpoint == "forecast"
                        and type(active_client).fetch_forecasts_batch is OpenMeteoClient.fetch_forecasts_batch
                    )
                    or (
                        endpoint == "archive"
                        and type(active_client).fetch_historical_batch is OpenMeteoClient.fetch_historical_batch
                    )
                )
            )
            if supports_batch:
                try:
                    if endpoint == "forecast":
                        batch_extractions = active_client.fetch_forecasts_batch(target_cities)
                    else:
                        assert archive_start is not None and archive_end is not None
                        batch_extractions = active_client.fetch_historical_batch(
                            target_cities, start_date=archive_start, end_date=archive_end
                        )
                    for extraction in batch_extractions:
                        saved = persist_bronze_record(
                            extraction=extraction,
                            run_id=resolved_run_id,
                            bronze_dir=bronze_dir,
                            engine=engine,
                            write_to_disk=write_to_disk,
                            write_to_db=write_to_db,
                            s3_storage=active_s3,
                            write_to_s3=use_s3,
                        )
                        results.append(saved)
                        completed_cities.add(extraction.city.city_name)
                    continue
                except Exception as exc:
                    log_structured_event(
                        logger,
                        logging.WARNING,
                        "batch_extraction_fallback",
                        f"Batch {endpoint} extraction failed ({exc}); falling back to per-city requests.",
                        run_id=resolved_run_id,
                        endpoint_type=endpoint,
                        already_persisted=len(completed_cities),
                        error=str(exc),
                    )

            remaining_cities = [
                city for city in target_cities if city.city_name not in completed_cities
            ]
            for city in remaining_cities:
                key = f"{city.city_name}:{endpoint}"
                try:
                    extraction: RawExtractionPayload
                    if endpoint == "forecast":
                        extraction = active_client.fetch_forecast(city)
                    else:
                        assert archive_start is not None and archive_end is not None
                        extraction = active_client.fetch_historical(
                            city, start_date=archive_start, end_date=archive_end
                        )

                    saved = persist_bronze_record(
                        extraction=extraction,
                        run_id=resolved_run_id,
                        bronze_dir=bronze_dir,
                        engine=engine,
                        write_to_disk=write_to_disk,
                        write_to_db=write_to_db,
                        s3_storage=active_s3,
                        write_to_s3=use_s3,
                    )
                    results.append(saved)
                except Exception as exc:
                    log_structured_event(
                        logger,
                        logging.ERROR,
                        "city_extraction_failed",
                        f"Failed extraction for {key}: {exc}",
                        exc_info=True,
                        run_id=resolved_run_id,
                        city=city.city_name,
                        endpoint_type=endpoint,
                        error=str(exc),
                    )
                    errors[key] = str(exc)
    finally:
        if owns_client:
            active_client.close()

    finished_at = datetime.now(timezone.utc)
    summary = ExtractionSummary(
        run_id=resolved_run_id,
        mode=mode,
        started_at=started_at,
        finished_at=finished_at,
        results=results,
        errors=errors,
    )

    failed = bool(errors) and (fail_on_partial_error or not results)
    if write_to_db and log_execution:
        _safe_log_execution_finish(
            execution_id=execution_id,
            status="FAILED" if failed else "SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_extracted=summary.total_hourly_records,
            records_loaded=summary.db_inserted_count,
            error_message=json.dumps(errors) if errors else None,
            metadata=summary.to_dict(),
            engine=engine,
        )

    if failed:
        raise ExtractionError(
            f"Weather extraction failed for {len(errors)} target(s): {errors}"
        )

    log_structured_event(
        logger,
        logging.INFO,
        "extraction_run_completed",
        f"Extraction run {resolved_run_id} completed: {len(results)} city-endpoints, "
        f"{summary.total_hourly_records} hourly records.",
        run_id=resolved_run_id,
        mode=mode,
        city_endpoints=len(results),
        total_hourly_records=summary.total_hourly_records,
        db_inserted_count=summary.db_inserted_count,
        db_deduplicated_count=summary.db_deduplicated_count,
    )
    return summary


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DATAFLOW Open-Meteo Bronze Ingestion CLI")
    parser.add_argument(
        "--mode",
        choices=["forecast", "archive", "both"],
        default="forecast",
        help="Open-Meteo endpoint mode to extract.",
    )
    parser.add_argument(
        "--cities",
        nargs="*",
        default=None,
        help="Optional subset of city names (defaults to all tracked cities).",
    )
    parser.add_argument("--start-date", default=None, help="Archive start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="Archive end date (YYYY-MM-DD).")
    parser.add_argument("--run-id", default=None, help="Optional explicit run identifier.")
    parser.add_argument(
        "--log-format",
        choices=["text", "json"],
        default=None,
        help="Override structured log format (default from LOG_FORMAT env var).",
    )
    parser.add_argument("--no-db", action="store_true", help="Skip PostgreSQL persistence.")
    parser.add_argument("--no-disk", action="store_true", help="Skip local JSON file writes.")
    s3_group = parser.add_mutually_exclusive_group()
    s3_group.add_argument("--s3", action="store_true", dest="s3_flag", default=None, help="Force S3 Data Lake upload.")
    s3_group.add_argument("--no-s3", action="store_false", dest="s3_flag", help="Disable S3 Data Lake upload.")
    return parser


def main() -> None:
    args = _build_cli_parser().parse_args()
    configure_logging(log_format=args.log_format)
    summary = extract_weather_data(
        mode=args.mode,
        cities=args.cities,
        start_date=args.start_date,
        end_date=args.end_date,
        run_id=args.run_id,
        write_to_db=not args.no_db,
        write_to_disk=not args.no_disk,
        write_to_s3=args.s3_flag,
    )
    print(json.dumps(summary.to_dict(), indent=2))


if __name__ == "__main__":
    main()
