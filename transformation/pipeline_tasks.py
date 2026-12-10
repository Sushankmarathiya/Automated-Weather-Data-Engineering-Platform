"""Reusable, Airflow-compatible task callables for the DATAFLOW weather pipeline."""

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

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection, initialize_schema
from ingestion.api_client import TRACKED_CITIES
from ingestion.extract import extract_weather_data
from transformation.clean import clean_bronze_records
from transformation.transform import (
    load_fact_weather_to_postgres,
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


def sanitize_run_id(raw_run_id: str, max_length: int = 64) -> str:
    """Normalize an Airflow or manual run_id to fit VARCHAR(64) safely."""
    cleaned = "".join(ch if ch.isalnum() or ch in ("-", "_", ".") else "_" for ch in str(raw_run_id))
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


def task_extract_weather_data(
    run_id: str,
    conf: dict[str, Any] | None = None,
    bronze_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 1: Ensure schema exists and extract Open-Meteo data into Bronze."""
    resolved_run_id = sanitize_run_id(run_id)
    cfg = conf or {}
    mode = cfg.get("mode", "forecast")
    cities = cfg.get("cities")
    start_date = cfg.get("start_date")
    end_date = cfg.get("end_date")

    initialize_schema(engine=engine)

    summary = extract_weather_data(
        mode=mode,
        cities=cities,
        start_date=start_date,
        end_date=end_date,
        run_id=resolved_run_id,
        dag_id=DAG_ID,
        bronze_dir=bronze_dir,
        engine=engine,
        write_to_disk=True,
        write_to_db=True,
        log_execution=True,
    )
    return summary.to_dict()


def task_validate_raw_data(
    run_id: str,
    source_run_id: str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 2: Validate raw Bronze records before transformation."""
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
        _log_task_event(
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


def task_transform_weather_data(
    run_id: str,
    source_run_id: str | None = None,
    silver_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 3: Clean, normalize, validate, and persist Silver Parquet dataset."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    silver_rows = 0

    try:
        from ingestion.raw_storage import fetch_bronze_records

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
        _log_task_event(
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


def task_load_to_postgres(
    run_id: str,
    silver_file_path: str | Path,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 4: Idempotently upsert Silver, Gold fact, and daily summary tables in PostgreSQL."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    silver_upserted = 0
    fact_upserted = 0

    try:
        df = load_silver_dataset(silver_file_path)
        silver_upserted = load_silver_to_postgres(df, engine=engine)
        fact_upserted = load_fact_weather_to_postgres(run_id=resolved_run_id, engine=engine)
        daily_upserted = refresh_daily_weather_summary(engine=engine)
        finished_at = datetime.now(timezone.utc)

        result = {
            "run_id": resolved_run_id,
            "silver_upserted": silver_upserted,
            "fact_upserted": fact_upserted,
            "daily_summary_upserted": daily_upserted,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="load_to_postgres",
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
        _log_task_event(
            run_id=resolved_run_id,
            task_name="load_to_postgres",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            records_loaded=fact_upserted,
            error_message=str(exc),
            engine=engine,
        )
        raise


def _run_dbt_cli(
    subcommand: Literal["run", "test"],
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
    logger.info("Executing dbt command: %s", " ".join(cmd))
    proc = subprocess.run(cmd, env=os.environ.copy(), capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"dbt {subcommand} failed (exit={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )
    return proc


def task_run_dbt_models(
    run_id: str,
    dbt_project_dir: Path | str | None = None,
    dbt_profiles_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 5: Execute dbt models to build staging, intermediate, and Gold mart tables."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)

    try:
        proc = _run_dbt_cli(
            "run",
            dbt_project_dir=dbt_project_dir,
            dbt_profiles_dir=dbt_profiles_dir,
        )
        finished_at = datetime.now(timezone.utc)
        result = {
            "run_id": resolved_run_id,
            "dbt_command": "run",
            "returncode": proc.returncode,
        }
        _log_task_event(
            run_id=resolved_run_id,
            task_name="run_dbt_models",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            metadata=result,
            engine=engine,
        )
        return result
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _log_task_event(
            run_id=resolved_run_id,
            task_name="run_dbt_models",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


def task_run_data_quality_checks(
    run_id: str,
    dbt_project_dir: Path | str | None = None,
    dbt_profiles_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 6: Run dbt schema/singular tests and Gold warehouse quality checks."""
    resolved_run_id = sanitize_run_id(run_id)
    started_at = datetime.now(timezone.utc)
    checks: list[ValidationCheckResult] = []

    try:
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

        with get_connection(engine=engine) as conn:
            city_count = int(
                conn.execute(
                    text("SELECT COUNT(DISTINCT city_id) FROM gold.mart_daily_city_weather")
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

        expected_cities = len(TRACKED_CITIES)
        checks.append(
            ValidationCheckResult(
                check_name="gold_tracked_cities_present",
                table_name="gold.mart_daily_city_weather",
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
        _log_task_event(
            run_id=resolved_run_id,
            task_name="run_data_quality_checks",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise


def task_generate_pipeline_report(
    run_id: str,
    report_dir: Path | str | None = None,
    engine: Engine | None = None,
) -> dict[str, Any]:
    """Task 7: Summarize run metrics and data quality outcomes into a structured report."""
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
        report_payload = {
            "run_id": resolved_run_id,
            "dag_id": DAG_ID,
            "generated_at": finished_at.isoformat(),
            "tasks_logged": [dict(r) for r in task_rows],
            "data_quality_checks": [dict(r) for r in dq_rows],
            "gold_daily_mart_rows": mart_rows,
        }

        tmp_path = out_dir / f".pipeline_report_{resolved_run_id}.json.tmp"
        tmp_path.write_text(json.dumps(report_payload, indent=2, default=str), encoding="utf-8")
        tmp_path.replace(report_path)

        _log_task_event(
            run_id=resolved_run_id,
            task_name="generate_pipeline_report",
            status="SUCCESS",
            started_at=started_at,
            finished_at=finished_at,
            records_processed=len(dq_rows),
            metadata={"report_path": str(report_path), "gold_daily_mart_rows": mart_rows},
            engine=engine,
        )
        logger.info("Generated pipeline report at %s", report_path)
        return {"run_id": resolved_run_id, "report_path": str(report_path)}
    except Exception as exc:
        finished_at = datetime.now(timezone.utc)
        _log_task_event(
            run_id=resolved_run_id,
            task_name="generate_pipeline_report",
            status="FAILED",
            started_at=started_at,
            finished_at=finished_at,
            error_message=str(exc),
            engine=engine,
        )
        raise
