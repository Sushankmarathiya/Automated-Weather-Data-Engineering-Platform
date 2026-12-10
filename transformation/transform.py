"""Silver transformation persistence and idempotent PostgreSQL warehouse loading."""

from __future__ import annotations

import argparse
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection, get_engine
from ingestion.extract import configure_logging, generate_run_id
from ingestion.raw_storage import fetch_bronze_records
from transformation.clean import SILVER_COLUMNS, clean_bronze_records
from transformation.validation import (
    DataValidationError,
    ValidationReport,
    record_data_quality_results,
    validate_raw_records,
    validate_silver_dataframe,
)

logger = logging.getLogger(__name__)
load_dotenv(override=False)

DEFAULT_SILVER_DIR = Path("data/silver")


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

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "bronze_records_read": self.bronze_records_read,
            "silver_rows_processed": self.silver_rows_processed,
            "silver_rows_upserted": self.silver_rows_upserted,
            "fact_rows_upserted": self.fact_rows_upserted,
            "daily_summary_rows_upserted": self.daily_summary_rows_upserted,
            "silver_file_path": str(self.silver_file_path) if self.silver_file_path else None,
            "raw_validation_passed": self.raw_validation_passed,
            "silver_validation_passed": self.silver_validation_passed,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
        }


def get_silver_dir(silver_dir: Path | str | None = None) -> Path:
    """Resolve the Silver directory path from argument or DATA_SILVER_DIR env var."""
    if silver_dir is not None:
        return Path(silver_dir)
    return Path(os.getenv("DATA_SILVER_DIR", str(DEFAULT_SILVER_DIR)).strip() or DEFAULT_SILVER_DIR)


def save_silver_dataset(
    df: pd.DataFrame,
    run_id: str,
    silver_dir: Path | str | None = None,
) -> Path:
    """Persist cleaned Silver DataFrame to Parquet atomically."""
    if df.empty:
        raise ValueError("Cannot save an empty Silver DataFrame.")

    base_dir = get_silver_dir(silver_dir)
    base_dir.mkdir(parents=True, exist_ok=True)

    file_path = base_dir / f"weather_silver_{run_id}.parquet"
    tmp_path = base_dir / f".weather_silver_{run_id}.parquet.tmp"
    df.to_parquet(tmp_path, index=False, engine="pyarrow")
    tmp_path.replace(file_path)

    latest_path = base_dir / "latest_weather_silver.parquet"
    latest_tmp = base_dir / ".latest_weather_silver.parquet.tmp"
    df.to_parquet(latest_tmp, index=False, engine="pyarrow")
    latest_tmp.replace(latest_path)

    logger.info("Saved %d Silver rows to %s", len(df), file_path)
    return file_path


def load_silver_dataset(file_path: Path | str) -> pd.DataFrame:
    """Load a persisted Silver Parquet file into a DataFrame."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Silver dataset file not found: {path}")
    return pd.read_parquet(path, engine="pyarrow")


def _to_py_scalar(value: Any) -> Any:
    """Convert Pandas/NumPy scalar values safely to native Python types for psycopg2."""
    if value is None or pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.bool_,)):
        return bool(value)
    return value


def load_silver_to_postgres(
    df: pd.DataFrame,
    engine: Engine | None = None,
) -> int:
    """Idempotently upsert cleaned Silver records into silver.stg_weather."""
    if df.empty:
        logger.warning("Empty Silver DataFrame passed to load_silver_to_postgres; 0 rows loaded.")
        return 0

    missing_cols = [c for c in SILVER_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Silver DataFrame missing required columns: {missing_cols}")

    ordered_df = df[list(SILVER_COLUMNS)]
    rows = [
        tuple(_to_py_scalar(val) for val in row)
        for row in ordered_df.itertuples(index=False, name=None)
    ]

    upsert_sql = """
        INSERT INTO silver.stg_weather (
            raw_id,
            run_id,
            city_name,
            latitude,
            longitude,
            observed_at,
            temperature_c,
            relative_humidity_pct,
            precipitation_mm,
            wind_speed_kmh,
            weather_code,
            data_type,
            ingested_at
        )
        VALUES %s
        ON CONFLICT (city_name, observed_at, data_type) DO UPDATE SET
            raw_id = EXCLUDED.raw_id,
            run_id = EXCLUDED.run_id,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            temperature_c = EXCLUDED.temperature_c,
            relative_humidity_pct = EXCLUDED.relative_humidity_pct,
            precipitation_mm = EXCLUDED.precipitation_mm,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            weather_code = EXCLUDED.weather_code,
            ingested_at = EXCLUDED.ingested_at,
            updated_at = NOW()
    """

    target_engine = engine or get_engine()
    raw_conn = target_engine.raw_connection()
    try:
        with raw_conn.cursor() as cursor:
            execute_values(cursor, upsert_sql, rows, page_size=2000)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        logger.exception("Failed upserting Silver rows into silver.stg_weather")
        raise
    finally:
        raw_conn.close()

    logger.info("Upserted %d rows into silver.stg_weather", len(rows))
    return len(rows)


def load_fact_weather_to_postgres(
    run_id: str | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load silver.stg_weather rows joined with gold.dim_city into gold.fact_weather."""
    upsert_sql = text(
        """
        INSERT INTO gold.fact_weather (
            city_id,
            observed_at,
            observation_date,
            temperature_c,
            relative_humidity_pct,
            precipitation_mm,
            wind_speed_kmh,
            weather_code,
            data_type,
            run_id
        )
        SELECT
            dc.city_id,
            sw.observed_at,
            (sw.observed_at AT TIME ZONE 'UTC')::DATE AS observation_date,
            sw.temperature_c,
            sw.relative_humidity_pct,
            sw.precipitation_mm,
            sw.wind_speed_kmh,
            sw.weather_code,
            sw.data_type,
            sw.run_id
        FROM silver.stg_weather sw
        INNER JOIN gold.dim_city dc
            ON LOWER(sw.city_name) = LOWER(dc.city_name)
        WHERE (:run_id IS NULL OR sw.run_id = :run_id)
        ON CONFLICT (city_id, observed_at, data_type) DO UPDATE SET
            temperature_c = EXCLUDED.temperature_c,
            relative_humidity_pct = EXCLUDED.relative_humidity_pct,
            precipitation_mm = EXCLUDED.precipitation_mm,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            weather_code = EXCLUDED.weather_code,
            run_id = EXCLUDED.run_id,
            updated_at = NOW()
        """
    )

    with get_connection(engine=engine) as conn:
        result = conn.execute(upsert_sql, {"run_id": run_id})
        affected = int(result.rowcount or 0)

    logger.info("Upserted %d rows into gold.fact_weather (run_id=%s)", affected, run_id)
    return affected


def refresh_daily_weather_summary(engine: Engine | None = None) -> int:
    """Recompute and upsert gold.daily_weather_summary from gold.fact_weather."""
    upsert_sql = text(
        """
        INSERT INTO gold.daily_weather_summary (
            city_id,
            summary_date,
            avg_temperature_c,
            min_temperature_c,
            max_temperature_c,
            avg_humidity_pct,
            total_precipitation_mm,
            avg_wind_speed_kmh,
            max_wind_speed_kmh,
            record_count
        )
        SELECT
            city_id,
            observation_date AS summary_date,
            ROUND(AVG(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
            ROUND(MIN(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
            ROUND(MAX(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
            ROUND(AVG(relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
            ROUND(COALESCE(SUM(precipitation_mm), 0)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
            ROUND(AVG(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
            ROUND(MAX(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
            COUNT(*)::INTEGER AS record_count
        FROM gold.fact_weather
        GROUP BY city_id, observation_date
        ON CONFLICT (city_id, summary_date) DO UPDATE SET
            avg_temperature_c = EXCLUDED.avg_temperature_c,
            min_temperature_c = EXCLUDED.min_temperature_c,
            max_temperature_c = EXCLUDED.max_temperature_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            total_precipitation_mm = EXCLUDED.total_precipitation_mm,
            avg_wind_speed_kmh = EXCLUDED.avg_wind_speed_kmh,
            max_wind_speed_kmh = EXCLUDED.max_wind_speed_kmh,
            record_count = EXCLUDED.record_count,
            updated_at = NOW()
        """
    )

    with get_connection(engine=engine) as conn:
        result = conn.execute(upsert_sql)
        affected = int(result.rowcount or 0)

    logger.info("Upserted %d rows into gold.daily_weather_summary", affected)
    return affected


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
) -> TransformationSummary:
    """Execute Bronze validation, Silver cleaning, Silver validation, and warehouse loading."""
    resolved_run_id = run_id or source_run_id or generate_run_id(prefix="transform")
    started_at = datetime.now(timezone.utc)

    silver_rows_processed = 0
    silver_rows_upserted = 0
    fact_rows_upserted = 0
    daily_rows_upserted = 0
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

        silver_df = clean_bronze_records(records, run_id=resolved_run_id)
        silver_rows_processed = len(silver_df)

        silver_report = validate_silver_dataframe(silver_df, run_id=resolved_run_id)
        if write_to_db:
            record_data_quality_results(silver_report, engine=engine)
        if not silver_report.is_valid:
            failed = [c.check_name for c in silver_report.failed_checks]
            raise DataValidationError(f"Silver data validation failed: {failed}")

        if write_to_disk:
            silver_file_path = save_silver_dataset(
                silver_df,
                run_id=resolved_run_id,
                silver_dir=silver_dir,
            )

        if write_to_db:
            silver_rows_upserted = load_silver_to_postgres(silver_df, engine=engine)
            fact_rows_upserted = load_fact_weather_to_postgres(
                run_id=resolved_run_id,
                engine=engine,
            )
            daily_rows_upserted = refresh_daily_weather_summary(engine=engine)

        finished_at = datetime.now(timezone.utc)
        summary = TransformationSummary(
            run_id=resolved_run_id,
            bronze_records_read=len(records),
            silver_rows_processed=silver_rows_processed,
            silver_rows_upserted=silver_rows_upserted,
            fact_rows_upserted=fact_rows_upserted,
            daily_summary_rows_upserted=daily_rows_upserted,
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


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DATAFLOW Silver Transformation & Load CLI")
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
    parser.add_argument("--no-disk", action="store_true", help="Skip Silver Parquet writes.")
    return parser


def main() -> None:
    configure_logging()
    args = _build_cli_parser().parse_args()
    summary = transform_and_load(
        run_id=args.run_id,
        source_run_id=args.source_run_id,
        endpoint_type=args.endpoint_type,
        write_to_db=not args.no_db,
        write_to_disk=not args.no_disk,
    )
    print(json.dumps(summary.to_dict(), indent=2))


if __name__ == "__main__":
    main()
