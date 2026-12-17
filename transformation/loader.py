"""Dedicated PostgreSQL & Parquet Load module with batch UPSERTs and transaction safety."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from psycopg2.extras import execute_values
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection, get_engine
from ingestion.config import S3DataLakeConfig
from ingestion.logging_config import log_structured_event
from ingestion.s3_storage import S3DataLakeStorage
from transformation.clean import SILVER_PG_COLUMNS
from transformation.config import ETLConfig
from transformation.exceptions import LoadError

logger = logging.getLogger(__name__)

DEFAULT_SILVER_DIR = Path("data/silver")


def get_silver_dir(silver_dir: Path | str | None = None) -> Path:
    """Resolve the Silver directory path from argument or DATA_SILVER_DIR env var."""
    if silver_dir is not None:
        return Path(silver_dir)
    return ETLConfig.from_env().silver_dir or DEFAULT_SILVER_DIR


def save_silver_dataset(
    df: pd.DataFrame,
    run_id: str,
    silver_dir: Path | str | None = None,
    *,
    s3_storage: S3DataLakeStorage | None = None,
    partition_dt: datetime | None = None,
) -> Path:
    """Persist cleaned Silver DataFrame to Parquet atomically (and optionally upload to S3)."""
    if df.empty:
        raise LoadError("Cannot save an empty Silver DataFrame.")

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

    log_structured_event(
        logger,
        logging.INFO,
        "silver_parquet_saved",
        f"Saved {len(df)} Silver rows to {file_path}",
        run_id=run_id,
        rows=len(df),
        path=str(file_path),
    )

    if s3_storage is not None or S3DataLakeConfig.from_env().enabled:
        active_s3 = s3_storage or S3DataLakeStorage()
        active_s3.upload_processed_file(
            file_path,
            run_id=run_id,
            partition_dt=partition_dt or datetime.now(timezone.utc),
        )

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
    *,
    batch_size: int | None = None,
) -> int:
    """Idempotently batch-UPSERT cleaned Silver records into silver.stg_weather."""
    if df.empty:
        logger.warning("Empty Silver DataFrame passed to load_silver_to_postgres; 0 rows loaded.")
        return 0

    missing_cols = [c for c in SILVER_PG_COLUMNS if c not in df.columns]
    if missing_cols:
        raise LoadError(f"Silver DataFrame missing required columns: {missing_cols}")

    page_size = batch_size or ETLConfig.from_env().db_batch_size
    ordered_df = df[list(SILVER_PG_COLUMNS)]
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
            execute_values(cursor, upsert_sql, rows, page_size=page_size)
        raw_conn.commit()
    except Exception as exc:
        raw_conn.rollback()
        log_structured_event(
            logger,
            logging.ERROR,
            "silver_postgres_load_failed",
            f"Failed upserting {len(rows)} rows into silver.stg_weather: {exc}",
            exc_info=True,
            rows=len(rows),
        )
        raise LoadError(f"Failed upserting Silver rows into silver.stg_weather: {exc}") from exc
    finally:
        raw_conn.close()

    log_structured_event(
        logger,
        logging.INFO,
        "silver_postgres_load_succeeded",
        f"Upserted {len(rows)} rows into silver.stg_weather",
        rows=len(rows),
        page_size=page_size,
    )
    return len(rows)


def load_fact_weather_to_postgres(
    run_id: str | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently UPSERT silver.stg_weather joined with gold.dim_city into gold.fact_weather."""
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

    log_structured_event(
        logger,
        logging.INFO,
        "fact_weather_load_succeeded",
        f"Upserted {affected} rows into gold.fact_weather",
        run_id=run_id,
        rows=affected,
    )
    return affected


def refresh_daily_weather_summary(
    engine: Engine | None = None,
    *,
    run_id: str | None = None,
) -> int:
    """Recompute and UPSERT gold.daily_weather_summary incrementally for touched dates."""
    scope_clause = (
        """
        WHERE (city_id, observation_date) IN (
            SELECT DISTINCT city_id, observation_date
            FROM gold.fact_weather
            WHERE run_id = :run_id
        )
        """
        if run_id is not None
        else ""
    )
    upsert_sql = text(
        f"""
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
        {scope_clause}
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

    params = {"run_id": run_id} if run_id is not None else {}
    with get_connection(engine=engine) as conn:
        result = conn.execute(upsert_sql, params)
        affected = int(result.rowcount or 0)

    log_structured_event(
        logger,
        logging.INFO,
        "daily_summary_refreshed",
        f"Upserted {affected} rows into gold.daily_weather_summary",
        run_id=run_id,
        rows=affected,
    )
    return affected


def load_normalized_observations_to_postgres(
    df: pd.DataFrame,
    run_id: str,
    engine: Engine | None = None,
    *,
    batch_size: int = 1000,
) -> int:
    """Upsert full extended Silver observations into public.weather_observations if migrated."""
    if df.empty:
        return 0

    with get_connection(engine=engine) as conn:
        has_norm = conn.execute(
            text("SELECT to_regclass('public.weather_observations') IS NOT NULL")
        ).scalar_one()
        if not has_norm:
            return 0
        loc_rows = conn.execute(
            text("SELECT city_name, location_id FROM public.locations")
        ).all()

    loc_map = {str(r.city_name).lower(): int(r.location_id) for r in loc_rows}
    if not loc_map:
        return 0

    payloads: list[dict[str, Any]] = []
    for row in df.to_dict(orient="records"):
        city_key = str(row.get("city_name", "")).strip().lower()
        location_id = loc_map.get(city_key)
        if location_id is None:
            continue
        obs_at = _to_py_scalar(row.get("observed_at"))
        payloads.append(
            {
                "location_id": location_id,
                "raw_id": None,
                "pipeline_run_pk": None,
                "run_id": str(row.get("run_id") or run_id),
                "observed_at": obs_at,
                "data_type": str(row.get("data_type") or "forecast"),
                "temperature_c": _to_py_scalar(row.get("temperature_c")),
                "relative_humidity_pct": _to_py_scalar(row.get("relative_humidity_pct")),
                "precipitation_mm": _to_py_scalar(row.get("precipitation_mm")),
                "rain_mm": _to_py_scalar(row.get("rain_mm")),
                "wind_speed_kmh": _to_py_scalar(row.get("wind_speed_kmh")),
                "wind_direction_deg": _to_py_scalar(row.get("wind_direction_deg")),
                "surface_pressure_hpa": _to_py_scalar(row.get("surface_pressure_hpa")),
                "pressure_msl_hpa": _to_py_scalar(row.get("pressure_msl_hpa")),
                "weather_code": _to_py_scalar(row.get("weather_code")),
                "weather_condition": _to_py_scalar(row.get("weather_condition")),
                "ingested_at": _to_py_scalar(row.get("ingested_at")) or datetime.now(timezone.utc),
            }
        )

    if not payloads:
        return 0

    try:
        from database.repository import WeatherWarehouseRepository

        repo = WeatherWarehouseRepository(engine=engine)
        upserted = repo.bulk_upsert_weather_observations(payloads, chunk_size=batch_size)
    except ImportError:
        # Airflow 2.10 worker containers run SQLAlchemy 1.4, where SA 2.0 DeclarativeBase
        # is unavailable; fall back to a parameterized psycopg2 batch UPSERT.
        upserted = _fallback_upsert_weather_observations(
            payloads, engine=engine, batch_size=batch_size
        )
    log_structured_event(
        logger,
        logging.INFO,
        "normalized_observations_upserted",
        f"Upserted {upserted} rows into public.weather_observations",
        run_id=run_id,
        rows=upserted,
    )
    return upserted


def _fallback_upsert_weather_observations(
    payloads: list[dict[str, Any]],
    *,
    engine: Engine | None = None,
    batch_size: int = 1000,
) -> int:
    """SQLAlchemy-version-agnostic batch UPSERT into public.weather_observations."""
    deduped: dict[tuple[int, Any, str], dict[str, Any]] = {}
    for row in payloads:
        key = (int(row["location_id"]), row["observed_at"], str(row["data_type"]))
        deduped[key] = row

    rows = []
    for r in deduped.values():
        obs_at = r["observed_at"]
        obs_date = obs_at.date() if hasattr(obs_at, "date") else obs_at
        rows.append(
            (
                r["location_id"],
                r["raw_id"],
                r["pipeline_run_pk"],
                r["run_id"],
                obs_at,
                obs_date,
                r["data_type"],
                r["temperature_c"],
                r["relative_humidity_pct"],
                r["precipitation_mm"],
                r["rain_mm"],
                r["wind_speed_kmh"],
                r["wind_direction_deg"],
                r["surface_pressure_hpa"],
                r["pressure_msl_hpa"],
                r["weather_code"],
                r["weather_condition"],
                r["ingested_at"],
            )
        )

    upsert_sql = """
        INSERT INTO public.weather_observations (
            location_id, raw_id, pipeline_run_pk, run_id, observed_at, observation_date,
            data_type, temperature_c, relative_humidity_pct, precipitation_mm, rain_mm,
            wind_speed_kmh, wind_direction_deg, surface_pressure_hpa, pressure_msl_hpa,
            weather_code, weather_condition, ingested_at
        )
        VALUES %s
        ON CONFLICT (location_id, observed_at, data_type) DO UPDATE SET
            run_id = EXCLUDED.run_id,
            temperature_c = EXCLUDED.temperature_c,
            relative_humidity_pct = EXCLUDED.relative_humidity_pct,
            precipitation_mm = EXCLUDED.precipitation_mm,
            rain_mm = EXCLUDED.rain_mm,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            wind_direction_deg = EXCLUDED.wind_direction_deg,
            surface_pressure_hpa = EXCLUDED.surface_pressure_hpa,
            pressure_msl_hpa = EXCLUDED.pressure_msl_hpa,
            weather_code = EXCLUDED.weather_code,
            weather_condition = EXCLUDED.weather_condition,
            ingested_at = EXCLUDED.ingested_at,
            updated_at = NOW()
    """
    target_engine = engine or get_engine()
    raw_conn = target_engine.raw_connection()
    try:
        with raw_conn.cursor() as cursor:
            execute_values(cursor, upsert_sql, rows, page_size=batch_size)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()
    return len(rows)
