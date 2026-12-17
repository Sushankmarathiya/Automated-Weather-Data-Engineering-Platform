"""Reusable, idempotent Airflow-compatible task callables for DATAFLOW."""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import requests
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import check_connection, get_connection, initialize_schema
from ingestion.api_client import (
    CITIES_BY_NAME,
    TRACKED_CITIES,
    CityLocation,
    OpenMeteoClient,
    OpenMeteoConfig,
    RawExtractionPayload,
    resolve_cities,
)
from ingestion.config import S3DataLakeConfig
from ingestion.extract import extract_weather_data
from ingestion.logging_config import log_structured_event
from ingestion.raw_storage import (
    fetch_bronze_records,
    get_bronze_dir,
    persist_bronze_record,
)
from ingestion.s3_storage import S3DataLakeStorage
from transformation.clean import clean_bronze_records
from transformation.transform import (
    load_fact_weather_to_postgres,
    load_normalized_observations_to_postgres,
    load_silver_dataset,
    load_silver_to_postgres,
    refresh_daily_weather_summary,
    save_silver_dataset,
    validate_bronze_step,
)
from transformation.validation import (
    DataValidationError,
    ValidationCheckResult,
    ValidationReport,
    record_data_quality_results,
    validate_silver_dataframe,
)

logger = logging.getLogger(__name__)
load_dotenv(override=False)

DAG_ID = "weather_data_pipeline"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DBT_DIR = PROJECT_ROOT / "dbt_project"


def _sync_medallion_to_normalized(
    *, run_id: str, engine: Engine | None = None
) -> dict[str, int]:
    """Sync Medallion rows to normalized 3NF tables, degrading gracefully on SA 1.4."""
    try:
        from database.repository import WeatherWarehouseRepository

        return WeatherWarehouseRepository(engine=engine).sync_from_medallion(run_id=run_id)
    except ImportError:
        logger.info(
            "Skipping ORM repository sync inside SQLAlchemy 1.4 worker for run_id=%s.",
            run_id,
        )
        return {"locations": 0, "pipeline_runs": 0, "weather_raw": 0, "weather_observations": 0}


def sanitize_run_id(raw_run_id: str, max_length: int = 64) -> str:
    """Normalize an Airflow or manual run_id to fit VARCHAR(64) safely."""
    cleaned = "".join(
        ch if ch.isalnum() or ch in ("-", "_", ".") else "_" for ch in str(raw_run_id)
    )
    return cleaned[:max_length] or "run_unknown"


def resolve_dbt_executable() -> str:
    """Locate the dbt CLI binary, preferring DBT_EXECUTABLE or isolated container venv."""
    configured = os.getenv("DBT_EXECUTABLE", "").strip()
    if configured:
        return configured

    isolated_venv_dbt = Path("/opt/dbt_venv/bin/dbt")
    if isolated_venv_dbt.is_file():
        return str(isolated_venv_dbt)

    sibling_name = "dbt.exe" if os.name == "nt" else "dbt"
    sibling = Path(sys.executable).parent / sibling_name
    if sibling.is_file():
        return str(sibling)

    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not locate 'dbt' executable.")


def _log_task_event(
    *,
    run_id: str,
    task_name: str,
    status: Literal["STARTED", "SUCCESS", "FAILED"],
    started_at: datetime,
    finished_at: datetime | None = None,
    records_extracted: int = 0,
    records_processed: int = 0,
    records_loaded: int = 0,
    error_message: str | None = None,
    metadata: dict[str, Any] | None = None,
    dag_id: str = DAG_ID,
    engine: Engine | None = None,
) -> None:
    """Record task lifecycle telemetry in monitoring.pipeline_execution_logs."""
    duration = (
        max(0.0, (finished_at - started_at).total_seconds())
        if finished_at is not None
        else None
    )
    sql = text(
        """
        INSERT INTO monitoring.pipeline_execution_logs (
            run_id, dag_id, task_name, status,
            records_extracted, records_processed, records_loaded,
            started_at, finished_at, duration_seconds,
            error_message, metadata
        )
        VALUES (
            :run_id, :dag_id, :task_name, :status,
            :records_extracted, :records_processed, :records_loaded,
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
                "records_extracted": records_extracted,
                "records_processed": records_processed,
                "records_loaded": records_loaded,
                "started_at": started_at,
                "finished_at": finished_at,
                "duration_seconds": duration,
                "error_message": error_message,
                "metadata": json.dumps(metadata or {}, default=str),
            },
        )


def _safe_log_failure_event(**kwargs: Any) -> None:
    """Best-effort FAILED status logger so DB errors never mask upstream task exceptions."""
    try:
        _log_task_event(**kwargs)
    except Exception:
        logger.exception(
            "Failed recording FAILED status in monitoring logs for task=%s (preserving root error).",
            kwargs.get("task_name"),
        )


def send_failure_notification(context: dict[str, Any]) -> None:
    """Emit structured failure log and optional HTTP webhook notification."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    dag_id = getattr(ti, "dag_id", DAG_ID)
    task_id = getattr(ti, "task_id", "unknown")
    run_id = getattr(dag_run, "run_id", "unknown")
    try_number = getattr(ti, "try_number", None)
    log_url = getattr(ti, "log_url", None)

    log_structured_event(
        logger,
        logging.ERROR,
        "airflow_task_failure",
        f"Airflow task failure | dag={dag_id} | task={task_id} | run_id={run_id} | exception={exc}",
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        try_number=try_number,
        log_url=log_url,
        error=str(exc),
    )

    webhook_url = os.getenv("AIRFLOW_FAILURE_WEBHOOK_URL", "").strip()
    if webhook_url:
        try:
            requests.post(
                webhook_url,
                json={
                    "text": (
                        f"[DATAFLOW ALERT] DAG `{dag_id}` task `{task_id}` failed "
                        f"(run_id={run_id}, try={try_number}): {exc}"
                    ),
                    "dag_id": dag_id,
                    "task_id": task_id,
                    "run_id": run_id,
                    "try_number": try_number,
                    "log_url": log_url,
                },
                timeout=5,
            )
        except Exception:
            logger.warning("Failed delivering Airflow failure webhook alert.", exc_info=True)


def _ensure_warehouse_bootstrapped(engine: Engine | None = None) -> None:
    """Bootstrap schema.sql only when core warehouse tables do not exist yet."""
    with get_connection(engine=engine) as conn:
        exists = conn.execute(
            text("SELECT to_regclass('bronze.raw_weather_data') IS NOT NULL")
        ).scalar_one()
    if not exists:
        initialize_schema(engine=engine)


# ==============================================================================
# 1. check_api_availability
# ==============================================================================


def task_check_api_availability(
    run_id: str,
    conf: dict[str, Any] | None = None,
    client: OpenMeteoClient | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 1: Verify PostgreSQL readiness and Open-Meteo endpoint reachability."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    cfg = conf or {}
    mode = str(cfg.get("mode", "forecast")).strip().lower()

    try:
        if not check_connection(engine=engine, max_attempts=3, delay_seconds=1.0):
            raise RuntimeError("PostgreSQL warehouse failed health check.")
        _ensure_warehouse_bootstrapped(engine=engine)

        probe_city = CITIES_BY_NAME.get("delhi") or TRACKED_CITIES[0]
        api_cfg = OpenMeteoConfig.from_env()
        owns_client = client is None
        active_client = client or OpenMeteoClient(config=api_cfg)
        endpoints_checked: list[str] = []

        try:
            if mode in ("forecast", "both"):
                active_client.fetch_forecast(probe_city, forecast_days=1, past_days=0)
                endpoints_checked.append("forecast")
            if mode in ("archive", "both"):
                from datetime import timedelta

                probe_date = (datetime.now(timezone.utc).date() - timedelta(days=3)).isoformat()
                probe_start = str(cfg.get("start_date") or probe_date)
                probe_end = str(cfg.get("end_date") or probe_start)
                active_client.fetch_historical(probe_city, probe_start, probe_end)
                endpoints_checked.append("archive")
        finally:
            if owns_client:
                active_client.close()

        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "postgres_healthy": True,
            "open_meteo_healthy": True,
            "endpoints_checked": endpoints_checked,
            "probe_city": probe_city.city_name,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="check_api_availability",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="check_api_availability",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 2. extract_weather_data
# ==============================================================================


def task_extract_weather_data(
    run_id: str,
    conf: dict[str, Any] | None = None,
    bronze_dir: Path | str | None = None,
    client: OpenMeteoClient | None = None,
    engine: Engine | None = None,
    persist_immediately: bool = True,
) -> dict[str, Any]:
    """Task 2: Extract Open-Meteo data once and stage/persist for downstream tasks."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    cfg = conf or {}
    mode = cfg.get("mode", "forecast")
    cities = cfg.get("cities")
    start_date = cfg.get("start_date")
    end_date = cfg.get("end_date")

    if persist_immediately:
        _ensure_warehouse_bootstrapped(engine=engine)
        summary = extract_weather_data(
            mode=mode,
            cities=cities,
            start_date=start_date,
            end_date=end_date,
            run_id=resolved_run_id,
            dag_id=DAG_ID,
            bronze_dir=bronze_dir,
            client=client,
            engine=engine,
            write_to_disk=True,
            write_to_db=True,
            log_execution=True,
        )
        return summary.to_dict()

    # Decoupled extraction mode: fetch API payloads ONCE and write staging bundle
    target_cities = resolve_cities(cities)
    staging_root = get_bronze_dir(bronze_dir) / "_staging"
    staging_root.mkdir(parents=True, exist_ok=True)
    staging_path = staging_root / f"{resolved_run_id}.json"

    try:
        modes_to_run: list[Literal["forecast", "archive"]] = (
            ["forecast", "archive"] if mode == "both" else [mode]
        )
        from ingestion.extract import _resolve_archive_dates

        archive_start = None
        archive_end = None
        if "archive" in modes_to_run:
            archive_start, archive_end = _resolve_archive_dates(start_date, end_date)

        # Idempotent retry guard: reuse existing staging file for the exact run_id
        # to avoid duplicate Open-Meteo API calls if store_raw_data or retries occur.
        if staging_path.is_file():
            existing_bundle = json.loads(staging_path.read_text(encoding="utf-8"))
            items = existing_bundle.get("items", [])
            if items:
                total_records = sum(
                    len((item.get("payload", {}).get("hourly") or {}).get("time") or [])
                    for item in items
                )
                result = {
                    "run_id": resolved_run_id,
                    "mode": mode,
                    "staging_file_path": str(staging_path),
                    "cities_succeeded": len(items),
                    "total_hourly_records": total_records,
                    "reused_staging": True,
                }
                log_structured_event(
                    logger,
                    logging.INFO,
                    "extract_reused_staging",
                    f"Reusing staged Open-Meteo payloads at {staging_path} (avoiding repeated API calls)",
                    run_id=resolved_run_id,
                    items=len(items),
                )
                return result

        owns_client = client is None
        active_client = client or OpenMeteoClient(config=OpenMeteoConfig.from_env())
        extracted_payloads: list[RawExtractionPayload] = []

        try:
            for endpoint in modes_to_run:
                supports_batch = len(target_cities) > 6 and (
                    (
                        endpoint == "forecast"
                        and type(active_client).fetch_forecasts_batch
                        is OpenMeteoClient.fetch_forecasts_batch
                    )
                    or (
                        endpoint == "archive"
                        and type(active_client).fetch_historical_batch
                        is OpenMeteoClient.fetch_historical_batch
                    )
                )
                if supports_batch:
                    if endpoint == "forecast":
                        extracted_payloads.extend(active_client.fetch_forecasts_batch(target_cities))
                    else:
                        assert archive_start is not None and archive_end is not None
                        extracted_payloads.extend(
                            active_client.fetch_historical_batch(
                                target_cities, start_date=archive_start, end_date=archive_end
                            )
                        )
                else:
                    for city in target_cities:
                        if endpoint == "forecast":
                            extracted_payloads.append(active_client.fetch_forecast(city))
                        else:
                            assert archive_start is not None and archive_end is not None
                            extracted_payloads.append(
                                active_client.fetch_historical(
                                    city, start_date=archive_start, end_date=archive_end
                                )
                            )
        finally:
            if owns_client:
                active_client.close()

        serialized_items = [
            {
                "city_name": ext.city.city_name,
                "latitude": ext.city.latitude,
                "longitude": ext.city.longitude,
                "state": ext.city.state,
                "country": ext.city.country,
                "timezone": ext.city.timezone,
                "is_capital": ext.city.is_capital,
                "endpoint_type": ext.endpoint_type,
                "request_url": ext.request_url,
                "extracted_at": ext.extracted_at.isoformat(),
                "source_system": ext.source_system,
                "payload": ext.payload,
            }
            for ext in extracted_payloads
        ]

        tmp_staging = staging_root / f".{resolved_run_id}.json.tmp"
        tmp_staging.write_text(
            json.dumps(
                {
                    "run_id": resolved_run_id,
                    "mode": mode,
                    "created_at": started_at.isoformat(),
                    "items": serialized_items,
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        tmp_staging.replace(staging_path)

        total_hourly = sum(ext.hourly_record_count for ext in extracted_payloads)
        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "mode": mode,
            "staging_file_path": str(staging_path),
            "cities_succeeded": len(extracted_payloads),
            "total_hourly_records": total_hourly,
            "reused_staging": False,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="extract_weather_data",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_extracted=total_hourly,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="extract_weather_data",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 3. store_raw_data
# ==============================================================================


def task_store_raw_data(
    run_id: str,
    staging_file_path: str | Path,
    bronze_dir: Path | str | None = None,
    s3_storage: S3DataLakeStorage | None = None,
    write_to_s3: bool | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 3: Idempotently persist staged Open-Meteo payloads to Bronze disk, S3, & Postgres."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    staging_file = Path(staging_file_path)

    try:
        if not staging_file.is_file():
            raise FileNotFoundError(f"Staging extraction file not found: {staging_file}")

        bundle = json.loads(staging_file.read_text(encoding="utf-8"))
        items = bundle.get("items", [])
        if not items:
            raise ValueError(f"Staging bundle {staging_file} contains zero payloads.")

        _ensure_warehouse_bootstrapped(engine=engine)

        use_s3 = (
            write_to_s3
            if write_to_s3 is not None
            else (s3_storage is not None or S3DataLakeConfig.from_env().enabled)
        )
        active_s3 = (s3_storage or S3DataLakeStorage()) if use_s3 else None

        raw_ids: list[int] = []
        db_inserts = 0
        db_deduped = 0
        files_written = 0
        s3_uploaded = 0
        total_hourly = 0

        for item in items:
            city_name = str(item["city_name"])
            city_obj = CITIES_BY_NAME.get(city_name.lower()) or CityLocation(
                city_name=city_name,
                latitude=float(item["latitude"]),
                longitude=float(item["longitude"]),
                state=str(item.get("state") or "Unknown"),
                country=str(item.get("country") or "India"),
                timezone=str(item.get("timezone") or "Asia/Kolkata"),
                is_capital=bool(item.get("is_capital", False)),
            )
            extraction = RawExtractionPayload(
                city=city_obj,
                endpoint_type=item["endpoint_type"],
                request_url=str(item["request_url"]),
                payload=item["payload"],
                extracted_at=datetime.fromisoformat(item["extracted_at"]),
                source_system=str(item.get("source_system") or "open-meteo"),
            )
            saved = persist_bronze_record(
                extraction=extraction,
                run_id=resolved_run_id,
                bronze_dir=bronze_dir,
                engine=engine,
                write_to_disk=True,
                write_to_db=True,
                s3_storage=active_s3,
                write_to_s3=use_s3,
            )
            if saved.raw_id is not None:
                raw_ids.append(saved.raw_id)
            if saved.db_inserted:
                db_inserts += 1
            elif saved.raw_id is not None:
                db_deduped += 1
            if saved.file_written:
                files_written += 1
            if saved.s3_uploaded:
                s3_uploaded += 1
            total_hourly += saved.record_count

        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "raw_ids": raw_ids,
            "stored_records": len(items),
            "db_inserted_count": db_inserts,
            "db_deduplicated_count": db_deduped,
            "files_written_count": files_written,
            "s3_uploaded_count": s3_uploaded,
            "total_hourly_records": total_hourly,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="store_raw_data",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_extracted=total_hourly,
            records_loaded=db_inserts,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="store_raw_data",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 4. validate_raw_data
# ==============================================================================


def task_validate_raw_data(
    run_id: str,
    source_run_id: str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 4: Validate raw Bronze records before transformation."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    bronze_count = 0

    try:
        raw_records, report = validate_bronze_step(
            run_id=resolved_run_id,
            source_run_id=sanitize_run_id(source_run_id) if source_run_id else None,
            engine=engine,
            record_dq=True,
        )
        bronze_count = len(raw_records)
        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "bronze_records_validated": bronze_count,
            "checks_passed": len(report.checks),
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="validate_raw_data",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=bronze_count,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="validate_raw_data",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=bronze_count,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 5. transform_weather_data
# ==============================================================================


def task_transform_weather_data(
    run_id: str,
    source_run_id: str | None = None,
    silver_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 5: Clean, normalize, validate, and persist Silver Parquet dataset."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    silver_rows = 0

    try:
        raw_records = fetch_bronze_records(
            run_id=sanitize_run_id(source_run_id) if source_run_id else None,
            engine=engine,
        )
        silver_df = clean_bronze_records(raw_records, run_id=resolved_run_id)
        silver_rows = len(silver_df)

        silver_report = validate_silver_dataframe(silver_df, run_id=resolved_run_id)
        record_data_quality_results(silver_report, engine=engine)
        if not silver_report.is_valid:
            failed = [c.check_name for c in silver_report.failed_checks]
            raise DataValidationError(f"Silver data validation failed: {failed}")

        silver_path = save_silver_dataset(
            silver_df,
            run_id=resolved_run_id,
            silver_dir=silver_dir,
            partition_dt=started_at,
        )
        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "silver_rows": silver_rows,
            "silver_file_path": str(silver_path),
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="transform_weather_data",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=silver_rows,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="transform_weather_data",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=silver_rows,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 6. load_postgresql
# ==============================================================================


def task_load_postgresql(
    run_id: str,
    silver_file_path: str | Path,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 6: Idempotently upsert Silver, Gold, & normalized tables in PostgreSQL."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    silver_upserted = 0
    fact_upserted = 0

    try:
        df = load_silver_dataset(silver_file_path)
        silver_upserted = load_silver_to_postgres(df, engine=engine)
        fact_upserted = load_fact_weather_to_postgres(run_id=resolved_run_id, engine=engine)
        daily_upserted = refresh_daily_weather_summary(engine=engine, run_id=resolved_run_id)
        normalized_upserted = load_normalized_observations_to_postgres(
            df, run_id=resolved_run_id, engine=engine
        )
        normalized_synced = _sync_medallion_to_normalized(
            run_id=resolved_run_id,
            engine=engine,
        )
        finished_at = datetime.now(timezone.utc)

        result = {
            "run_id": resolved_run_id,
            "silver_upserted": silver_upserted,
            "fact_upserted": fact_upserted,
            "daily_summary_upserted": daily_upserted,
            "normalized_observations_upserted": normalized_upserted,
            "normalized_synced": normalized_synced,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="load_postgresql",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=len(df),
            records_loaded=fact_upserted,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="load_postgresql",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            records_loaded=fact_upserted,
            error_message=str(exc),
            engine=engine,
        )
        raise


task_load_to_postgres = task_load_postgresql


# ==============================================================================
# 7. run_data_quality_checks
# ==============================================================================


def task_run_data_quality_checks(
    run_id: str,
    dbt_project_dir: Path | str | None = None,
    dbt_profiles_dir: Path | str | None = None,
    engine: Engine | None = None,
    run_dbt_tests: bool = False,
) -> dict[str, Any]:
    """Task 7: Execute PostgreSQL warehouse integrity and data quality checks."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    checks: list[ValidationCheckResult] = []

    try:
        with get_connection(engine=engine) as conn:
            city_count = int(
                conn.execute(
                    text("SELECT COUNT(DISTINCT city_id) FROM gold.fact_weather")
                ).scalar_one()
            )
            fact_count = int(
                conn.execute(text("SELECT COUNT(*) FROM gold.fact_weather")).scalar_one()
            )
            null_fact_cities = int(
                conn.execute(
                    text("SELECT COUNT(*) FROM gold.fact_weather WHERE city_id IS NULL")
                ).scalar_one()
            )
            invalid_ranges = int(
                conn.execute(
                    text(
                        """
                        SELECT COUNT(*) FROM gold.fact_weather
                        WHERE (temperature_c IS NOT NULL AND (temperature_c < -90 OR temperature_c > 65))
                           OR (relative_humidity_pct IS NOT NULL AND (relative_humidity_pct < 0 OR relative_humidity_pct > 100))
                           OR (precipitation_mm IS NOT NULL AND precipitation_mm < 0)
                        """
                    )
                ).scalar_one()
            )
            duplicate_fact_keys = int(
                conn.execute(
                    text(
                        """
                        SELECT COUNT(*) FROM (
                            SELECT city_id, observed_at, data_type
                            FROM gold.fact_weather
                            GROUP BY city_id, observed_at, data_type
                            HAVING COUNT(*) > 1
                        ) dups
                        """
                    )
                ).scalar_one()
            )
            latest_extracted_at = conn.execute(
                text("SELECT MAX(extracted_at) FROM bronze.raw_weather_data")
            ).scalar_one()

        max_lag_hours = float(os.getenv("DATA_FRESHNESS_MAX_LAG_HOURS", "24.0").strip())
        if latest_extracted_at is not None:
            ref_ts = (
                latest_extracted_at
                if latest_extracted_at.tzinfo is not None
                else latest_extracted_at.replace(tzinfo=timezone.utc)
            )
            lag_hours = max(0.0, round((datetime.now(timezone.utc) - ref_ts).total_seconds() / 3600.0, 2))
            freshness_status = "PASS" if lag_hours <= max_lag_hours else "WARN"
            freshness_failed = 0 if lag_hours <= max_lag_hours else 1
        else:
            lag_hours = None
            freshness_status = "WARN"
            freshness_failed = 1

        expected_cities = len(TRACKED_CITIES)
        checks.append(
            ValidationCheckResult(
                check_name="gold_tracked_cities_present",
                table_name="gold.fact_weather",
                layer="gold",
                status="PASS" if city_count >= expected_cities else ("WARN" if city_count >= 6 else "FAIL"),
                records_checked=city_count,
                records_failed=max(0, expected_cities - city_count),
                details={"distinct_cities": city_count, "expected_cities": expected_cities},
            )
        )
        checks.append(
            ValidationCheckResult(
                check_name="gold_fact_weather_non_empty_and_valid_fk",
                table_name="gold.fact_weather",
                layer="gold",
                status="PASS" if fact_count > 0 and null_fact_cities == 0 else "FAIL",
                records_checked=fact_count,
                records_failed=null_fact_cities,
                details={"fact_count": fact_count, "null_city_ids": null_fact_cities},
            )
        )
        checks.append(
            ValidationCheckResult(
                check_name="gold_fact_weather_no_duplicates_and_valid_ranges",
                table_name="gold.fact_weather",
                layer="gold",
                status="PASS" if duplicate_fact_keys == 0 and invalid_ranges == 0 else "FAIL",
                records_checked=fact_count,
                records_failed=duplicate_fact_keys + invalid_ranges,
                details={
                    "duplicate_keys": duplicate_fact_keys,
                    "out_of_range_rows": invalid_ranges,
                },
            )
        )
        checks.append(
            ValidationCheckResult(
                check_name="gold_data_freshness_sla",
                table_name="bronze.raw_weather_data",
                layer="gold",
                status=freshness_status,
                records_checked=1,
                records_failed=freshness_failed,
                details={
                    "latest_extracted_at": latest_extracted_at.isoformat()
                    if latest_extracted_at is not None
                    else None,
                    "freshness_lag_hours": lag_hours,
                    "sla_max_lag_hours": max_lag_hours,
                },
            )
        )

        if run_dbt_tests:
            proc = _run_dbt_cli(
                "test",
                dbt_project_dir=dbt_project_dir,
                dbt_profiles_dir=dbt_profiles_dir,
            )
            checks.append(
                ValidationCheckResult(
                    check_name="dbt_schema_and_singular_tests",
                    table_name="gold.mart_daily_city_weather",
                    layer="gold",
                    status="PASS",
                    records_checked=1,
                    records_failed=0,
                    details={"returncode": proc.returncode},
                )
            )

        report = ValidationReport(run_id=resolved_run_id, layer="gold", checks=checks)
        record_data_quality_results(report, engine=engine)
        if not report.is_valid:
            raise DataValidationError("Gold warehouse quality check failed.")

        finished_at = datetime.now(timezone.utc)
        result = report.to_dict()
        _log_task_event(
            run_id=resolved_run_id,
            task_name="run_data_quality_checks",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=fact_count,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="run_data_quality_checks",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


# ==============================================================================
# 8. execute_dbt_models
# ==============================================================================


def _run_dbt_cli(
    subcommand: Literal["build", "run", "test"],
    dbt_project_dir: Path | str | None = None,
    dbt_profiles_dir: Path | str | None = None,
) -> subprocess.CompletedProcess[str]:
    project_dir = Path(dbt_project_dir or os.getenv("DBT_PROJECT_DIR", str(DEFAULT_DBT_DIR)))
    profiles_dir = Path(dbt_profiles_dir or os.getenv("DBT_PROFILES_DIR", str(project_dir)))
    dbt_bin = resolve_dbt_executable()

    cmd = [
        dbt_bin,
        subcommand,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
    ]
    timeout_sec = int(os.getenv("DBT_COMMAND_TIMEOUT_SECONDS", "300").strip())
    logger.info("Executing dbt command: %s", " ".join(cmd))
    proc = subprocess.run(
        cmd,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_sec,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"dbt {subcommand} failed (exit={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )
    return proc


def task_execute_dbt_models(
    run_id: str,
    dbt_project_dir: Path | str | None = None,
    dbt_profiles_dir: Path | str | None = None,
    engine: Engine | None = None,
    run_tests: bool = True,
) -> dict[str, Any]:
    """Task 8: Execute dbt models and validate resulting marts with dbt test."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)

    try:
        if run_tests:
            build_proc = _run_dbt_cli(
                "build",
                dbt_project_dir=dbt_project_dir,
                dbt_profiles_dir=dbt_profiles_dir,
            )
            returncode = build_proc.returncode
            test_returncode: int | None = build_proc.returncode
            cmd_used = "build"
        else:
            run_proc = _run_dbt_cli(
                "run",
                dbt_project_dir=dbt_project_dir,
                dbt_profiles_dir=dbt_profiles_dir,
            )
            returncode = run_proc.returncode
            test_returncode = None
            cmd_used = "run"

        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "dbt_command": cmd_used,
            "returncode": returncode,
            "test_returncode": test_returncode,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="execute_dbt_models",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="execute_dbt_models",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


task_run_dbt_models = task_execute_dbt_models


# ==============================================================================
# 9. generate_pipeline_report
# ==============================================================================


def task_generate_pipeline_report(
    run_id: str,
    report_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 9: Summarize run metrics, DQ results, & dbt mart rows into a structured report."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)

    try:
        with get_connection(engine=engine) as conn:
            task_rows = conn.execute(
                text(
                    """
                    SELECT task_name, status, records_extracted, records_processed,
                           records_loaded, duration_seconds
                    FROM monitoring.pipeline_execution_logs
                    WHERE run_id = :run_id
                    ORDER BY execution_id ASC
                    """
                ),
                {"run_id": resolved_run_id},
            ).mappings().all()

            dq_rows = conn.execute(
                text(
                    """
                    SELECT check_name, layer, status, records_checked, records_failed
                    FROM monitoring.data_quality_results
                    WHERE run_id = :run_id
                    ORDER BY dq_id ASC
                    """
                ),
                {"run_id": resolved_run_id},
            ).mappings().all()

            mart_rows = int(
                conn.execute(text("SELECT COUNT(*) FROM gold.mart_daily_city_weather")).scalar_one()
            )

        out_dir = Path(report_dir or os.getenv("LOG_DIR", "logs"))
        out_dir.mkdir(parents=True, exist_ok=True)
        report_path = out_dir / f"pipeline_report_{resolved_run_id}.json"

        finished_at = datetime.now(timezone.utc)
        total_task_duration = round(
            sum(float(r.get("duration_seconds") or 0.0) for r in task_rows),
            2,
        )
        report_payload = {
            "run_id": resolved_run_id,
            "dag_id": DAG_ID,
            "generated_at": finished_at.isoformat(),
            "total_pipeline_duration_seconds": total_task_duration,
            "tasks_logged": [dict(r) for r in task_rows],
            "data_quality_checks": [dict(r) for r in dq_rows],
            "gold_daily_mart_rows": mart_rows,
        }

        tmp_path = out_dir / f".pipeline_report_{resolved_run_id}.json.tmp"
        tmp_path.write_text(json.dumps(report_payload, indent=2, default=str), encoding="utf-8")
        tmp_path.replace(report_path)

        s3_analytics_uri: str | None = None
        if S3DataLakeConfig.from_env().enabled:
            analytics_upload = S3DataLakeStorage().upload_analytics_file(
                report_path,
                dataset_name=f"pipeline_report_{resolved_run_id}.json",
                partition_dt=finished_at,
            )
            s3_analytics_uri = analytics_upload.s3_uri

        _log_task_event(
            run_id=resolved_run_id,
            task_name="generate_pipeline_report",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=len(dq_rows),
            metadata={
                "report_path": str(report_path),
                "gold_daily_mart_rows": mart_rows,
                "s3_analytics_uri": s3_analytics_uri,
            },
            engine=engine,
        )
        _sync_medallion_to_normalized(run_id=resolved_run_id, engine=engine)
        logger.info("Generated pipeline report at %s", report_path)
        result = {"run_id": resolved_run_id, "report_path": str(report_path)}
        if s3_analytics_uri:
            result["s3_analytics_uri"] = s3_analytics_uri
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _safe_log_failure_event(
            run_id=resolved_run_id,
            task_name="generate_pipeline_report",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise
