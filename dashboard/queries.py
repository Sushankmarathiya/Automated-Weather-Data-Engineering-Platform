"""Parameterized PostgreSQL queries and KPI aggregations for the DATAFLOW dashboard."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from database.connection import get_engine

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class OverviewKPIs:
    """High-level platform KPIs shown on the Overview header."""

    total_weather_records: int
    total_cities: int
    latest_ingestion_time: datetime | None
    pipeline_success_rate: float
    avg_temperature_c: float | None


@dataclass(frozen=True)
class MonitoringSummary:
    """Aggregated Data Engineering monitoring metrics."""

    total_executions: int
    successful_runs: int
    failed_runs: int
    total_records_extracted: int
    total_records_processed: int


def _read_df(
    query: str,
    params: dict[str, Any] | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        return pd.read_sql_query(text(query), conn, params=params or {})


def fetch_overview_kpis(engine: Engine | None = None) -> OverviewKPIs:
    """Compute platform-wide Overview KPIs from Gold, Bronze, and Monitoring tables."""
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        fact_row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*)::BIGINT AS total_records,
                    ROUND(AVG(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temp
                FROM gold.fact_weather
                """
            )
        ).mappings().one()

        city_count = int(
            conn.execute(
                text("SELECT COUNT(*) FROM gold.dim_city WHERE is_active = TRUE")
            ).scalar_one()
        )

        latest_ingested = conn.execute(
            text("SELECT MAX(extracted_at) FROM bronze.raw_weather_data")
        ).scalar_one()

        run_stats = conn.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status IN ('SUCCESS', 'FAILED'))::BIGINT AS terminal_count,
                    COUNT(*) FILTER (WHERE status = 'SUCCESS')::BIGINT AS success_count
                FROM monitoring.pipeline_execution_logs
                """
            )
        ).mappings().one()

    terminal_count = int(run_stats["terminal_count"] or 0)
    success_count = int(run_stats["success_count"] or 0)
    success_rate = round((success_count / terminal_count) * 100.0, 1) if terminal_count > 0 else 0.0

    avg_temp = float(fact_row["avg_temp"]) if fact_row["avg_temp"] is not None else None
    return OverviewKPIs(
        total_weather_records=int(fact_row["total_records"] or 0),
        total_cities=city_count,
        latest_ingestion_time=latest_ingested,
        pipeline_success_rate=success_rate,
        avg_temperature_c=avg_temp,
    )


def fetch_available_cities(engine: Engine | None = None) -> list[str]:
    """Return active city names ordered alphabetically."""
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        rows = conn.execute(
            text("SELECT city_name FROM gold.dim_city WHERE is_active = TRUE ORDER BY city_name")
        ).scalars().all()
    return [str(r) for r in rows]


def fetch_city_catalog(engine: Engine | None = None) -> pd.DataFrame:
    """Return active city names paired with their State / Union Territory."""
    query = """
        SELECT city_name, state, latitude, longitude
        FROM gold.dim_city
        WHERE is_active = TRUE
        ORDER BY state ASC, city_name ASC
    """
    return _read_df(query, engine=engine)


def fetch_observation_date_bounds(engine: Engine | None = None) -> tuple[date | None, date | None]:
    """Return (min_date, max_date) present in gold.fact_weather without loading fact rows."""
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT
                    MIN(observation_date) AS min_date,
                    MAX(observation_date) AS max_date
                FROM gold.fact_weather
                """
            )
        ).mappings().one()
    return row["min_date"], row["max_date"]


def fetch_hourly_weather(
    cities: list[str] | None = None,
    data_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Fetch hourly weather observations joined with city metadata."""
    clauses = ["1=1"]
    params: dict[str, Any] = {}

    if cities is not None:
        if len(cities) == 0:
            return pd.DataFrame()
        clauses.append("dc.city_name = ANY(:cities)")
        params["cities"] = list(cities)
    if data_type and data_type != "all":
        clauses.append("fw.data_type = :data_type")
        params["data_type"] = data_type
    if start_date is not None:
        clauses.append("fw.observation_date >= :start_date")
        params["start_date"] = start_date
    if end_date is not None:
        clauses.append("fw.observation_date <= :end_date")
        params["end_date"] = end_date

    where_sql = " AND ".join(clauses)
    query = f"""
        SELECT
            dc.city_name,
            dc.state,
            dc.latitude,
            dc.longitude,
            fw.observed_at,
            fw.observation_date,
            fw.temperature_c,
            fw.relative_humidity_pct,
            fw.precipitation_mm,
            fw.wind_speed_kmh,
            fw.weather_code,
            fw.data_type
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        WHERE {where_sql}
        ORDER BY fw.observed_at ASC, dc.city_name ASC
    """
    return _read_df(query, params=params, engine=engine)


def fetch_daily_weather_trends(
    cities: list[str] | None = None,
    data_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Fetch daily city weather trends from dbt Gold mart (with daily_summary fallback)."""
    clauses = ["1=1"]
    params: dict[str, Any] = {}

    if cities is not None:
        if len(cities) == 0:
            return pd.DataFrame()
        clauses.append("city_name = ANY(:cities)")
        params["cities"] = list(cities)
    if data_type and data_type != "all":
        clauses.append("data_type = :data_type")
        params["data_type"] = data_type
    if start_date is not None:
        clauses.append("observation_date >= :start_date")
        params["start_date"] = start_date
    if end_date is not None:
        clauses.append("observation_date <= :end_date")
        params["end_date"] = end_date

    where_sql = " AND ".join(clauses)
    mart_query = f"""
        SELECT
            city_name,
            state,
            observation_date,
            data_type,
            avg_temperature_c,
            min_temperature_c,
            max_temperature_c,
            avg_humidity_pct,
            total_precipitation_mm,
            avg_wind_speed_kmh,
            dominant_weather_condition,
            temp_7d_moving_avg_c,
            precip_7d_rolling_mm,
            temp_anomaly_vs_city_avg_c
        FROM gold.mart_city_weather_trends
        WHERE {where_sql}
        ORDER BY observation_date ASC, city_name ASC
    """
    try:
        return _read_df(mart_query, params=params, engine=engine)
    except SQLAlchemyError as exc:
        logger.warning("Falling back to gold.daily_weather_summary (dbt mart unavailable): %s", exc)
        fallback_clauses = ["1=1"]
        if cities:
            fallback_clauses.append("dc.city_name = ANY(:cities)")
        if start_date is not None:
            fallback_clauses.append("ds.summary_date >= :start_date")
        if end_date is not None:
            fallback_clauses.append("ds.summary_date <= :end_date")
        fallback_where = " AND ".join(fallback_clauses)
        fallback_query = f"""
            SELECT
                dc.city_name,
                dc.state,
                ds.summary_date AS observation_date,
                'all' AS data_type,
                ds.avg_temperature_c,
                ds.min_temperature_c,
                ds.max_temperature_c,
                ds.avg_humidity_pct,
                ds.total_precipitation_mm,
                ds.avg_wind_speed_kmh,
                NULL::TEXT AS dominant_weather_condition,
                ds.avg_temperature_c AS temp_7d_moving_avg_c,
                ds.total_precipitation_mm AS precip_7d_rolling_mm,
                0.0::DOUBLE PRECISION AS temp_anomaly_vs_city_avg_c
            FROM gold.daily_weather_summary ds
            INNER JOIN gold.dim_city dc ON ds.city_id = dc.city_id
            WHERE {fallback_where}
            ORDER BY ds.summary_date ASC, dc.city_name ASC
        """
        return _read_df(fallback_query, params=params, engine=engine)


def fetch_city_comparison(
    cities: list[str] | None = None,
    data_type: str | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Aggregate city-level weather comparison statistics."""
    clauses = ["1=1"]
    params: dict[str, Any] = {}
    if cities is not None:
        if len(cities) == 0:
            return pd.DataFrame()
        clauses.append("dc.city_name = ANY(:cities)")
        params["cities"] = list(cities)
    if data_type and data_type != "all":
        clauses.append("fw.data_type = :data_type")
        params["data_type"] = data_type

    where_sql = " AND ".join(clauses)
    query = f"""
        SELECT
            dc.city_name,
            dc.state,
            dc.latitude,
            dc.longitude,
            COUNT(*)::INTEGER AS record_count,
            ROUND(AVG(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
            ROUND(MIN(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
            ROUND(MAX(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
            ROUND(AVG(fw.relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
            ROUND(COALESCE(SUM(fw.precipitation_mm), 0)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
            ROUND(AVG(fw.wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
            ROUND(MAX(fw.wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        WHERE {where_sql}
        GROUP BY dc.city_name, dc.state, dc.latitude, dc.longitude
        ORDER BY avg_temperature_c DESC NULLS LAST, dc.city_name ASC
    """
    return _read_df(query, params=params, engine=engine)


def fetch_monitoring_summary(engine: Engine | None = None) -> MonitoringSummary:
    """Summarize execution telemetry across pipeline runs."""
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*)::BIGINT AS total_executions,
                    COUNT(*) FILTER (WHERE status = 'SUCCESS')::BIGINT AS successful_runs,
                    COUNT(*) FILTER (WHERE status = 'FAILED')::BIGINT AS failed_runs,
                    COALESCE(SUM(records_extracted), 0)::BIGINT AS total_records_extracted,
                    COALESCE(SUM(records_processed), 0)::BIGINT AS total_records_processed
                FROM monitoring.pipeline_execution_logs
                """
            )
        ).mappings().one()

    return MonitoringSummary(
        total_executions=int(row["total_executions"] or 0),
        successful_runs=int(row["successful_runs"] or 0),
        failed_runs=int(row["failed_runs"] or 0),
        total_records_extracted=int(row["total_records_extracted"] or 0),
        total_records_processed=int(row["total_records_processed"] or 0),
    )


def fetch_pipeline_execution_history(
    limit: int = 100,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Return recent pipeline task execution logs ordered newest first."""
    query = """
        SELECT
            execution_id,
            run_id,
            dag_id,
            task_name,
            status,
            records_extracted,
            records_processed,
            records_loaded,
            started_at,
            finished_at,
            ROUND(COALESCE(duration_seconds, 0)::NUMERIC, 2)::DOUBLE PRECISION AS duration_seconds,
            error_message
        FROM monitoring.pipeline_execution_logs
        ORDER BY started_at DESC, execution_id DESC
        LIMIT :limit
    """
    return _read_df(query, params={"limit": limit}, engine=engine)


def fetch_data_quality_results(
    limit: int = 150,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Return recent data quality audit records ordered newest first."""
    query = """
        SELECT
            dq_id,
            run_id,
            check_name,
            table_name,
            layer,
            status,
            records_checked,
            records_failed,
            checked_at
        FROM monitoring.data_quality_results
        ORDER BY checked_at DESC, dq_id DESC
        LIMIT :limit
    """
    return _read_df(query, params={"limit": limit}, engine=engine)
