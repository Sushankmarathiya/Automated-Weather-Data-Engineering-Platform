"""Weather data extraction orchestrator for the DATAFLOW Bronze layer."""

from __future__ import annotations

import argparse
import json
import logging
import os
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
from ingestion.raw_storage import BronzeSaveResult, persist_bronze_record

logger = logging.getLogger(__name__)
load_dotenv(override=False)

ExtractionMode = Literal["forecast", "archive", "both"]


class ExtractionError(RuntimeError):
    """Raised when one or more city extractions fail."""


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
            "raw_ids": self.raw_ids,
            "errors": self.errors,
        }


def configure_logging(
    log_dir: Path | str | None = None,
    level: str | None = None,
) -> None:
    """Configure console and file logging idempotently."""
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    resolved_dir = Path(log_dir or os.getenv("LOG_DIR", "logs"))
    resolved_dir.mkdir(parents=True, exist_ok=True)
    log_file = resolved_dir / "dataflow.log"

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, resolved_level, logging.INFO))

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )

    if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler) for h in root_logger.handlers):
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        root_logger.addHandler(stream_handler)

    target_resolved = str(log_file.resolve())
    if not any(
        isinstance(h, logging.FileHandler) and str(Path(h.baseFilename).resolve()) == target_resolved
        for h in root_logger.handlers
    ):
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)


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
        execution_id = _log_execution_start(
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

    try:
        for endpoint in modes_to_run:
            can_batch = (
                len(target_cities) > 6
                and type(active_client).fetch_forecasts_batch is OpenMeteoClient.fetch_forecasts_batch
            )
            if can_batch:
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
                        )
                        results.append(saved)
                    continue
                except Exception as exc:
                    logger.warning(
                        "Batch %s extraction failed (%s); falling back to per-city requests.",
                        endpoint,
                        exc,
                    )

            for city in target_cities:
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
                    )
                    results.append(saved)
                except Exception as exc:
                    logger.exception("Failed extraction for %s", key)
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
        _log_execution_finish(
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

    logger.info(
        "Extraction run %s completed: %d city-endpoints, %d hourly records (%d DB inserts, %d deduplicated).",
        resolved_run_id,
        len(results),
        summary.total_hourly_records,
        summary.db_inserted_count,
        summary.db_deduplicated_count,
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
        help="Optional subset of city names (defaults to all 6 tracked cities).",
    )
    parser.add_argument("--start-date", default=None, help="Archive start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="Archive end date (YYYY-MM-DD).")
    parser.add_argument("--run-id", default=None, help="Optional explicit run identifier.")
    parser.add_argument("--no-db", action="store_true", help="Skip PostgreSQL persistence.")
    parser.add_argument("--no-disk", action="store_true", help="Skip local JSON file writes.")
    return parser


def main() -> None:
    configure_logging()
    args = _build_cli_parser().parse_args()
    summary = extract_weather_data(
        mode=args.mode,
        cities=args.cities,
        start_date=args.start_date,
        end_date=args.end_date,
        run_id=args.run_id,
        write_to_db=not args.no_db,
        write_to_disk=not args.no_disk,
    )
    print(json.dumps(summary.to_dict(), indent=2))


if __name__ == "__main__":
    main()
