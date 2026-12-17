"""Modular ETL coordinator combining Extract, Validate, Transform, and Load stages."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Literal

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection, initialize_schema, reset_engine
from ingestion.api_client import OpenMeteoClient
from ingestion.extract import (
    ExtractionMode,
    configure_logging,
    extract_weather_data,
    generate_run_id,
)
from ingestion.logging_config import log_structured_event
from ingestion.raw_storage import fetch_bronze_records
from ingestion.s3_storage import S3DataLakeStorage
from transformation.clean import SILVER_COLUMNS, SILVER_PG_COLUMNS, clean_bronze_records
from transformation.config import ETLConfig
from transformation.exceptions import ETLError, LoadError, TransformationError
from transformation.loader import (
    DEFAULT_SILVER_DIR,
    get_silver_dir,
    load_fact_weather_to_postgres,
    load_normalized_observations_to_postgres,
    load_silver_dataset,
    load_silver_to_postgres,
    refresh_daily_weather_summary,
    save_silver_dataset,
)
from transformation.validation import (
    DataValidationError,
    ValidationReport,
    record_data_quality_results,
    validate_raw_records,
    validate_silver_dataframe,
)

logger = logging.getLogger(__name__)
load_dotenv(override=False)

__all__ = [
    "DEFAULT_SILVER_DIR",
    "DataValidationError",
    "ETLError",
    "LoadError",
    "SILVER_COLUMNS",
    "SILVER_PG_COLUMNS",
    "TransformationError",
    "TransformationSummary",
    "get_silver_dir",
    "load_fact_weather_to_postgres",
    "load_normalized_observations_to_postgres",
    "load_silver_dataset",
    "load_silver_to_postgres",
    "refresh_daily_weather_summary",
    "run_etl_pipeline",
    "save_silver_dataset",
    "transform_and_load",
    "validate_bronze_step",
]


@dataclass(frozen=True)
class TransformationSummary:
    """Summary of a Silver transformation and PostgreSQL warehouse load."""

    run_id: str
    bronze_records_read: int
    silver_rows_processed: int
    silver_rows_upserted: int
    fact_rows_upserted: int
    daily_summary_rows_upserted: int
    silver_file_path: Path | None
    raw_validation_passed: bool
    silver_validation_passed: bool
    started_at: datetime
    finished_at: datetime
    normalized_rows_upserted: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "bronze_records_read": self.bronze_records_read,
            "silver_rows_processed": self.silver_rows_processed,
            "silver_rows_upserted": self.silver_rows_upserted,
            "fact_rows_upserted": self.fact_rows_upserted,
            "daily_summary_rows_upserted": self.daily_summary_rows_upserted,
            "normalized_rows_upserted": self.normalized_rows_upserted,
            "silver_file_path": str(self.silver_file_path) if self.silver_file_path else None,
            "raw_validation_passed": self.raw_validation_passed,
            "silver_validation_passed": self.silver_validation_passed,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
        }


def _insert_execution_log(
    run_id: str,
    dag_id: str,
    task_name: str,
    status: Literal["STARTED", "SUCCESS", "FAILED"],
    started_at: datetime,
    finished_at: datetime | None = None,
    records_processed: int = 0,
    records_loaded: int = 0,
    error_message: str | None = None,
    metadata: dict[str, Any] | None = None,
    engine: Engine | None = None,
) -> None:
    duration = (
        max(0.0, (finished_at - started_at).total_seconds())
        if finished_at is not None
        else None
    )
    sql = text(
        """
        INSERT INTO monitoring.pipeline_execution_logs (
            run_id, dag_id, task_name, status,
            records_processed, records_loaded,
            started_at, finished_at, duration_seconds,
            error_message, metadata
        )
        VALUES (
            :run_id, :dag_id, :task_name, :status,
            :records_processed, :records_loaded,
            :started_at, :finished_at, :duration_seconds,
            :error_message, CAST(:metadata AS JSONB)
        )
        """
    )
    with get_connection(engine=engine) as conn:
        conn.execute(
            sql,
            {
                "run_id": run_id,
                "dag_id": dag_id,
                "task_name": task_name,
                "status": status,
                "records_processed": records_processed,
                "records_loaded": records_loaded,
                "started_at": started_at,
                "finished_at": finished_at,
                "duration_seconds": duration,
                "error_message": error_message,
                "metadata": json.dumps(metadata or {}, default=str),
            },
        )


def validate_bronze_step(
    run_id: str,
    source_run_id: str | None = None,
    endpoint_type: str | None = None,
    engine: Engine | None = None,
    record_dq: bool = True,
) -> tuple[list[dict[str, Any]], ValidationReport]:
    """Fetch Bronze records and validate them prior to Silver transformation."""
    raw_records = fetch_bronze_records(
        run_id=source_run_id,
        endpoint_type=endpoint_type,
        engine=engine,
    )
    report = validate_raw_records(raw_records=raw_records, run_id=run_id)
    if record_dq:
        record_data_quality_results(report, engine=engine)
    if not report.is_valid:
        failed_names = [c.check_name for c in report.failed_checks]
        raise DataValidationError(f"Raw Bronze validation failed: {failed_names}")
    return raw_records, report


def transform_and_load(
    run_id: str | None = None,
    source_run_id: str | None = None,
    endpoint_type: str | None = None,
    dag_id: str = "weather_data_pipeline",
    silver_dir: Path | str | None = None,
    engine: Engine | None = None,
    write_to_disk: bool = True,
    write_to_db: bool = True,
    raw_records: list[dict[str, Any]] | None = None,
    etl_config: ETLConfig | None = None,
    s3_storage: S3DataLakeStorage | None = None,
) -> TransformationSummary:
    """Execute Bronze validation, Silver transformation, DQ validation, and warehouse load."""
    cfg = etl_config or ETLConfig.from_env()
    resolved_run_id = run_id or source_run_id or generate_run_id(prefix="transform")
    started_at = datetime.now(timezone.utc)

    silver_rows_processed = 0
    silver_rows_upserted = 0
    fact_rows_upserted = 0
    daily_rows_upserted = 0
    normalized_rows_upserted = 0
    silver_file_path: Path | None = None
    raw_report: ValidationReport | None = None
    silver_report: ValidationReport | None = None

    try:
        records = (
            raw_records
            if raw_records is not None
            else fetch_bronze_records(
                run_id=source_run_id,
                endpoint_type=endpoint_type,
                engine=engine,
            )
        )

        raw_report = validate_raw_records(records, run_id=resolved_run_id)
        if write_to_db:
            record_data_quality_results(raw_report, engine=engine)
        if not raw_report.is_valid:
            failed = [c.check_name for c in raw_report.failed_checks]
            raise DataValidationError(f"Raw Bronze validation failed: {failed}")

        silver_df: pd.DataFrame = clean_bronze_records(
            records, run_id=resolved_run_id, config=cfg
        )
        silver_rows_processed = len(silver_df)

        silver_report = validate_silver_dataframe(
            silver_df, run_id=resolved_run_id, config=cfg
        )
        if write_to_db:
            record_data_quality_results(silver_report, engine=engine)
        if not silver_report.is_valid:
            failed = [c.check_name for c in silver_report.failed_checks]
            raise DataValidationError(f"Silver data validation failed: {failed}")

        if write_to_disk:
            silver_file_path = save_silver_dataset(
                silver_df,
                run_id=resolved_run_id,
                silver_dir=silver_dir or cfg.silver_dir,
                s3_storage=s3_storage,
                partition_dt=started_at,
            )

        if write_to_db:
            silver_rows_upserted = load_silver_to_postgres(
                silver_df,
                engine=engine,
                batch_size=cfg.db_batch_size,
            )
            fact_rows_upserted = load_fact_weather_to_postgres(
                run_id=resolved_run_id,
                engine=engine,
            )
            daily_rows_upserted = refresh_daily_weather_summary(
                engine=engine,
                run_id=resolved_run_id,
            )
            if cfg.sync_normalized_schema:
                normalized_rows_upserted = load_normalized_observations_to_postgres(
                    silver_df,
                    run_id=resolved_run_id,
                    engine=engine,
                    batch_size=cfg.db_batch_size,
                )

        finished_at = datetime.now(timezone.utc)
        summary = TransformationSummary(
            run_id=resolved_run_id,
            bronze_records_read=len(records),
            silver_rows_processed=silver_rows_processed,
            silver_rows_upserted=silver_rows_upserted,
            fact_rows_upserted=fact_rows_upserted,
            daily_summary_rows_upserted=daily_rows_upserted,
            normalized_rows_upserted=normalized_rows_upserted,
            silver_file_path=silver_file_path,
            raw_validation_passed=raw_report.is_valid,
            silver_validation_passed=silver_report.is_valid,
            started_at=started_at,
            finished_at=finished_at,
        )

        if write_to_db:
            _insert_execution_log(
                run_id=resolved_run_id,
                dag_id=dag_id,
                task_name="transform_and_load",
                status="SUCCESS",
                started_at=started_at,
                finished_at=finished_at,
                records_processed=silver_rows_processed,
                records_loaded=fact_rows_upserted,
                metadata=summary.to_dict(),
                engine=engine,
            )

        log_structured_event(
            logger,
            logging.INFO,
            "transform_and_load_completed",
            f"Completed ETL Transform+Load for run_id={resolved_run_id}",
            run_id=resolved_run_id,
            silver_rows=silver_rows_processed,
            fact_upserted=fact_rows_upserted,
            normalized_upserted=normalized_rows_upserted,
        )
        return summary
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        if write_to_db:
            try:
                _insert_execution_log(
                    run_id=resolved_run_id,
                    dag_id=dag_id,
                    task_name="transform_and_load",
                    status="FAILED",
                    started_at=started_at,
                    finished_at=finished_at,
                    records_processed=silver_rows_processed,
                    records_loaded=fact_rows_upserted,
                    error_message=str(exc),
                    engine=engine,
                )
            except Exception:
                logger.exception("Failed to record FAILED status in pipeline_execution_logs.")
        raise


def run_etl_pipeline(
    *,
    mode: ExtractionMode = "forecast",
    cities: list[str] | tuple[str, ...] | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    run_id: str | None = None,
    bronze_dir: Path | str | None = None,
    silver_dir: Path | str | None = None,
    client: OpenMeteoClient | None = None,
    engine: Engine | None = None,
    s3_storage: S3DataLakeStorage | None = None,
    write_to_disk: bool = True,
    write_to_db: bool = True,
    write_to_s3: bool | None = None,
    ensure_schema: bool = False,
) -> dict[str, Any]:
    """Run the complete end-to-end Extract -> Validate -> Transform -> Load ETL pipeline."""
    resolved_run_id = run_id or generate_run_id(prefix="etl")
    started_at = datetime.now(timezone.utc)

    if write_to_db and ensure_schema:
        initialize_schema(engine=engine)

    extraction = extract_weather_data(
        mode=mode,
        cities=cities,
        start_date=start_date,
        end_date=end_date,
        run_id=resolved_run_id,
        bronze_dir=bronze_dir,
        client=client,
        engine=engine,
        write_to_disk=write_to_disk,
        write_to_db=write_to_db,
        log_execution=write_to_db,
        s3_storage=s3_storage,
        write_to_s3=write_to_s3,
    )

    transform_summary = transform_and_load(
        run_id=resolved_run_id,
        source_run_id=resolved_run_id if write_to_db else None,
        silver_dir=silver_dir,
        engine=engine,
        write_to_disk=write_to_disk,
        write_to_db=write_to_db,
        s3_storage=s3_storage,
    )

    if write_to_db:
        from database.repository import WeatherWarehouseRepository

        WeatherWarehouseRepository(engine=engine).upsert_pipeline_run(
            run_id=resolved_run_id,
            status="SUCCESS",
            trigger_source="etl_cli",
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            records_extracted=extraction.total_hourly_records,
            records_processed=transform_summary.silver_rows_processed,
            records_loaded=transform_summary.fact_rows_upserted,
            metadata_json={
                "extraction": extraction.to_dict(),
                "transformation": transform_summary.to_dict(),
            },
        )

    return {
        "run_id": resolved_run_id,
        "extraction": extraction.to_dict(),
        "transformation": transform_summary.to_dict(),
    }


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DATAFLOW Modular ETL Pipeline Runner")
    parser.add_argument(
        "--full-pipeline",
        action="store_true",
        help="Run complete Extract -> Validate -> Transform -> Load flow instead of Transform+Load only.",
    )
    parser.add_argument("--mode", choices=["forecast", "archive", "both"], default="forecast")
    parser.add_argument("--cities", nargs="*", default=None)
    parser.add_argument("--start-date", default=None)
    parser.add_argument("--end-date", default=None)
    parser.add_argument("--run-id", default=None, help="Run ID to tag transformed records.")
    parser.add_argument(
        "--source-run-id",
        default=None,
        help="Filter Bronze rows by specific extraction run_id (defaults to latest per city).",
    )
    parser.add_argument(
        "--endpoint-type",
        choices=["forecast", "archive"],
        default=None,
        help="Optional Bronze endpoint type filter.",
    )
    parser.add_argument("--no-db", action="store_true", help="Skip PostgreSQL loads.")
    parser.add_argument("--no-disk", action="store_true", help="Skip Parquet/JSON disk writes.")
    return parser


_shutdown_event = threading.Event()


def install_graceful_shutdown_handlers(
    on_signal: Callable[[int], None] | None = None,
) -> threading.Event:
    """Register SIGINT/SIGTERM handlers for graceful shutdown in CLI and container runs."""
    _shutdown_event.clear()

    def _handler(signum: int, _frame: Any) -> None:
        _shutdown_event.set()
        logger.warning("Received termination signal (%s); initiating graceful shutdown.", signum)
        if on_signal is not None:
            on_signal(signum)

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handler)
            except ValueError:
                # Raised if called outside the main thread (e.g. inside worker threads/tests)
                pass
    return _shutdown_event


def is_shutdown_requested() -> bool:
    """Return True if SIGINT or SIGTERM has been received."""
    return _shutdown_event.is_set()


def main() -> None:
    configure_logging()
    install_graceful_shutdown_handlers()
    args = _build_cli_parser().parse_args()
    try:
        if args.full_pipeline:
            output = run_etl_pipeline(
                mode=args.mode,
                cities=args.cities,
                start_date=args.start_date,
                end_date=args.end_date,
                run_id=args.run_id,
                write_to_db=not args.no_db,
                write_to_disk=not args.no_disk,
                ensure_schema=not args.no_db,
            )
            print(json.dumps(output, indent=2))
            return

        summary = transform_and_load(
            run_id=args.run_id,
            source_run_id=args.source_run_id,
            endpoint_type=args.endpoint_type,
            write_to_db=not args.no_db,
            write_to_disk=not args.no_disk,
        )
        print(json.dumps(summary.to_dict(), indent=2))
    finally:
        reset_engine()


if __name__ == "__main__":
    main()
