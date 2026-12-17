"""Parameterized PostgreSQL queries and KPI aggregations for the DATAFLOW dashboard."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, timezone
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
class FilteredWeatherKPIs:
    """Filter-aware weather summary KPIs displayed on the Overview section."""

    avg_temperature_c: float | None
    max_temperature_c: float | None
    min_temperature_c: float | None
    avg_humidity_pct: float | None
    total_rainfall_mm: float
    total_observations: int
    city_count: int


@dataclass(frozen=True)
class MonitoringSummary:
    """Aggregated Data Engineering monitoring metrics."""

    total_executions: int
    successful_runs: int
    failed_runs: int
    total_records_extracted: int
    total_records_processed: int


@dataclass(frozen=True)
class PipelineStatusOverview:
    """Operational pipeline health and data quality status summary."""

    last_successful_execution: datetime | None
    current_pipeline_status: str
    total_records_ingested: int
    failed_pipeline_executions: int
    successful_executions: int
    total_executions: int
    data_quality_status: str
    dq_pass_rate: float
    dq_total_checks: int
    dq_failed_checks: int


_WMO_CODE_LABELS: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    71: "Slight snow",
    73: "Moderate snow",
    75: "Heavy snow",
    80: "Rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    95: "Thunderstorm",
    96: "Thunderstorm w/ hail",
    99: "Severe thunderstorm",
}


def resolve_weather_condition(weather_code: Any) -> str:
    """Map numeric WMO weather codes to concise weather condition labels."""
    if weather_code is None or pd.isna(weather_code):
        return "Unknown"
    try:
        code_int = int(weather_code)
    except (TypeError, ValueError):
        return "Unknown"
    return _WMO_CODE_LABELS.get(code_int, f"Code {code_int}")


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


def _build_weather_filter_clauses(
    *,
    cities: list[str] | None,
    data_type: str | None,
    start_date: date | None,
    end_date: date | None,
    city_col: str = "dc.city_name",
    type_col: str = "fw.data_type",
    date_col: str = "fw.observation_date",
) -> tuple[bool, str, dict[str, Any]]:
    """Build parameterized WHERE SQL fragment and return (empty_shortcut, sql, params)."""
    if cities is not None and len(cities) == 0:
        return True, "", {}

    clauses = ["1=1"]
    params: dict[str, Any] = {}
    if cities is not None:
        clauses.append(f"{city_col} = ANY(:cities)")
        params["cities"] = list(cities)
    if data_type and data_type != "all":
        clauses.append(f"{type_col} = :data_type")
        params["data_type"] = data_type
    if start_date is not None:
        clauses.append(f"{date_col} >= :start_date")
        params["start_date"] = start_date
    if end_date is not None:
        clauses.append(f"{date_col} <= :end_date")
        params["end_date"] = end_date
    return False, " AND ".join(clauses), params


def fetch_filtered_weather_kpis(
    cities: list[str] | None = None,
    data_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    engine: Engine | None = None,
) -> FilteredWeatherKPIs:
    """Compute filter-aware Overview weather KPIs from PostgreSQL fact tables."""
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=start_date,
        end_date=end_date,
    )
    if empty:
        return FilteredWeatherKPIs(
            avg_temperature_c=None,
            max_temperature_c=None,
            min_temperature_c=None,
            avg_humidity_pct=None,
            total_rainfall_mm=0.0,
            total_observations=0,
            city_count=0,
        )

    query = f"""
        SELECT
            ROUND(AVG(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
            ROUND(MAX(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
            ROUND(MIN(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
            ROUND(AVG(fw.relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
            ROUND(COALESCE(SUM(fw.precipitation_mm), 0)::NUMERIC, 2)::DOUBLE PRECISION AS total_rainfall_mm,
            COUNT(*)::BIGINT AS total_observations,
            COUNT(DISTINCT fw.city_id)::INTEGER AS city_count
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        WHERE {where_sql}
    """
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        row = conn.execute(text(query), params).mappings().one()

    return FilteredWeatherKPIs(
        avg_temperature_c=(
            float(row["avg_temperature_c"]) if row["avg_temperature_c"] is not None else None
        ),
        max_temperature_c=(
            float(row["max_temperature_c"]) if row["max_temperature_c"] is not None else None
        ),
        min_temperature_c=(
            float(row["min_temperature_c"]) if row["min_temperature_c"] is not None else None
        ),
        avg_humidity_pct=(
            float(row["avg_humidity_pct"]) if row["avg_humidity_pct"] is not None else None
        ),
        total_rainfall_mm=float(row["total_rainfall_mm"] or 0.0),
        total_observations=int(row["total_observations"] or 0),
        city_count=int(row["city_count"] or 0),
    )


def fetch_enriched_hourly_observations(
    cities: list[str] | None = None,
    data_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Fetch normalized hourly observations (with pressure, wind direction & condition fallback)."""
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=start_date,
        end_date=end_date,
        city_col="loc.city_name",
        type_col="wo.data_type",
        date_col="wo.observation_date",
    )
    if empty:
        return pd.DataFrame()

    norm_query = f"""
        SELECT
            loc.city_name,
            loc.state,
            loc.latitude,
            loc.longitude,
            wo.observed_at,
            wo.observation_date,
            wo.temperature_c,
            wo.relative_humidity_pct,
            wo.precipitation_mm,
            COALESCE(wo.rain_mm, wo.precipitation_mm) AS rain_mm,
            wo.wind_speed_kmh,
            wo.wind_direction_deg,
            wo.surface_pressure_hpa,
            wo.pressure_msl_hpa,
            wo.weather_code,
            wo.weather_condition,
            wo.data_type,
            wo.ingested_at
        FROM public.weather_observations wo
        INNER JOIN public.locations loc ON wo.location_id = loc.location_id
        WHERE {where_sql}
        ORDER BY wo.observed_at ASC, loc.city_name ASC
    """
    try:
        df = _read_df(norm_query, params=params, engine=engine)
        if not df.empty:
            if "weather_condition" in df.columns:
                df["weather_condition"] = df.apply(
                    lambda r: r["weather_condition"] or resolve_weather_condition(r["weather_code"]),
                    axis=1,
                )
            return df
    except SQLAlchemyError as exc:
        logger.debug("Normalized weather_observations query unavailable, using gold.fact_weather: %s", exc)

    fallback_df = fetch_hourly_weather(
        cities=cities,
        data_type=data_type,
        start_date=start_date,
        end_date=end_date,
        engine=engine,
    )
    if fallback_df.empty:
        return fallback_df

    fallback_df = fallback_df.copy()
    fallback_df["rain_mm"] = fallback_df["precipitation_mm"]
    fallback_df["wind_direction_deg"] = None
    fallback_df["surface_pressure_hpa"] = None
    fallback_df["pressure_msl_hpa"] = None
    fallback_df["weather_condition"] = fallback_df["weather_code"].apply(resolve_weather_condition)
    return fallback_df


def fetch_live_weather_snapshot(
    cities: list[str] | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Fetch the most recent stored observation per city from PostgreSQL (no live API calls)."""
    if cities is not None and len(cities) == 0:
        return pd.DataFrame()

    params: dict[str, Any] = {}
    city_filter_norm = ""
    city_filter_gold = ""
    if cities is not None:
        city_filter_norm = "WHERE loc.city_name = ANY(:cities)"
        city_filter_gold = "WHERE dc.city_name = ANY(:cities)"
        params["cities"] = list(cities)

    norm_query = f"""
        SELECT DISTINCT ON (loc.location_id)
            loc.city_name,
            loc.state,
            loc.latitude,
            loc.longitude,
            wo.observed_at,
            wo.observation_date,
            wo.temperature_c,
            wo.relative_humidity_pct,
            wo.precipitation_mm,
            COALESCE(wo.rain_mm, wo.precipitation_mm) AS rain_mm,
            wo.wind_speed_kmh,
            wo.wind_direction_deg,
            wo.surface_pressure_hpa,
            wo.pressure_msl_hpa,
            wo.weather_code,
            wo.weather_condition,
            wo.data_type
        FROM public.weather_observations wo
        INNER JOIN public.locations loc ON wo.location_id = loc.location_id
        {city_filter_norm}
        ORDER BY loc.location_id, wo.observed_at DESC, wo.ingested_at DESC
    """
    try:
        df = _read_df(norm_query, params=params, engine=engine)
        if not df.empty:
            df["weather_condition"] = df.apply(
                lambda r: r["weather_condition"] or resolve_weather_condition(r["weather_code"]),
                axis=1,
            )
            return df.sort_values("city_name").reset_index(drop=True)
    except SQLAlchemyError as exc:
        logger.debug("Live snapshot fallback to gold.fact_weather: %s", exc)

    gold_query = f"""
        SELECT DISTINCT ON (dc.city_id)
            dc.city_name,
            dc.state,
            dc.latitude,
            dc.longitude,
            fw.observed_at,
            fw.observation_date,
            fw.temperature_c,
            fw.relative_humidity_pct,
            fw.precipitation_mm,
            fw.precipitation_mm AS rain_mm,
            fw.wind_speed_kmh,
            NULL::DOUBLE PRECISION AS wind_direction_deg,
            NULL::DOUBLE PRECISION AS surface_pressure_hpa,
            NULL::DOUBLE PRECISION AS pressure_msl_hpa,
            fw.weather_code,
            fw.data_type
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        {city_filter_gold}
        ORDER BY dc.city_id, fw.observed_at DESC, fw.loaded_at DESC
    """
    df = _read_df(gold_query, params=params, engine=engine)
    if not df.empty:
        df["weather_condition"] = df["weather_code"].apply(resolve_weather_condition)
        df = df.sort_values("city_name").reset_index(drop=True)
    return df


def fetch_daily_temperature_analytics(
    cities: list[str] | None = None,
    data_type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Query dbt gold.mart_daily_temperature with gold.fact_weather aggregation fallback."""
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=start_date,
        end_date=end_date,
        city_col="city_name",
        type_col="data_type",
        date_col="observation_date",
    )
    if empty:
        return pd.DataFrame()

    mart_query = f"""
        SELECT
            city_name,
            state,
            observation_date,
            data_type,
            avg_temperature_c,
            min_temperature_c,
            max_temperature_c,
            diurnal_temp_range_c,
            temp_7d_moving_avg_c,
            day_over_day_temp_delta_c,
            heat_stress_flag,
            observation_count
        FROM gold.mart_daily_temperature
        WHERE {where_sql}
        ORDER BY observation_date ASC, city_name ASC
    """
    try:
        df = _read_df(mart_query, params=params, engine=engine)
        if not df.empty:
            return df
    except SQLAlchemyError as exc:
        logger.debug("Falling back from mart_daily_temperature: %s", exc)

    _, fb_where, _ = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=start_date,
        end_date=end_date,
    )
    fallback_query = f"""
        SELECT
            dc.city_name,
            dc.state,
            fw.observation_date,
            fw.data_type,
            ROUND(AVG(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
            ROUND(MIN(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
            ROUND(MAX(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
            ROUND((MAX(fw.temperature_c) - MIN(fw.temperature_c))::NUMERIC, 2)::DOUBLE PRECISION AS diurnal_temp_range_c,
            COUNT(*)::INTEGER AS observation_count
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        WHERE {fb_where}
        GROUP BY dc.city_name, dc.state, fw.observation_date, fw.data_type
        ORDER BY fw.observation_date ASC, dc.city_name ASC
    """
    df = _read_df(fallback_query, params=params, engine=engine)
    if df.empty:
        return df

    df = df.sort_values(["city_name", "data_type", "observation_date"]).copy()
    df["temp_7d_moving_avg_c"] = (
        df.groupby(["city_name", "data_type"])["avg_temperature_c"]
        .transform(lambda s: s.rolling(7, min_periods=1).mean().round(2))
    )
    df["day_over_day_temp_delta_c"] = (
        df.groupby(["city_name", "data_type"])["avg_temperature_c"].diff().round(2)
    )
    df["heat_stress_flag"] = df.apply(
        lambda r: (
            "Extreme Heat"
            if pd.notna(r["max_temperature_c"]) and r["max_temperature_c"] >= 40.0
            else (
                "High Heat"
                if pd.notna(r["max_temperature_c"]) and r["max_temperature_c"] >= 35.0
                else (
                    "Cold Stress"
                    if pd.notna(r["min_temperature_c"]) and r["min_temperature_c"] <= 5.0
                    else "Normal"
                )
            )
        ),
        axis=1,
    )
    return df.sort_values(["observation_date", "city_name"]).reset_index(drop=True)


def fetch_monthly_weather_trends(
    cities: list[str] | None = None,
    data_type: str | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Query dbt gold.mart_monthly_weather_trends with PostgreSQL monthly aggregation fallback."""
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=None,
        end_date=None,
        city_col="city_name",
        type_col="data_type",
        date_col="observation_month",
    )
    if empty:
        return pd.DataFrame()

    mart_query = f"""
        SELECT
            city_name,
            state,
            observation_month,
            data_type,
            avg_temperature_c,
            max_temperature_c,
            min_temperature_c,
            avg_humidity_pct,
            total_precipitation_mm,
            rainy_days_count,
            avg_wind_speed_kmh,
            max_wind_speed_kmh,
            observation_count,
            mom_temp_delta_c
        FROM gold.mart_monthly_weather_trends
        WHERE {where_sql}
        ORDER BY observation_month ASC, city_name ASC
    """
    try:
        df = _read_df(mart_query, params=params, engine=engine)
        if not df.empty:
            return df
    except SQLAlchemyError as exc:
        logger.debug("Falling back from mart_monthly_weather_trends: %s", exc)

    _, fb_where, _ = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=None,
        end_date=None,
    )
    fallback_query = f"""
        WITH daily_rain AS (
            SELECT
                dc.city_name,
                dc.state,
                DATE_TRUNC('month', fw.observation_date)::DATE AS observation_month,
                fw.observation_date,
                fw.data_type,
                SUM(COALESCE(fw.precipitation_mm, 0)) AS day_precip
            FROM gold.fact_weather fw
            INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
            WHERE {fb_where}
            GROUP BY dc.city_name, dc.state, DATE_TRUNC('month', fw.observation_date)::DATE, fw.observation_date, fw.data_type
        ),
        rainy_days AS (
            SELECT
                city_name,
                observation_month,
                data_type,
                COUNT(*) FILTER (WHERE day_precip > 0)::INTEGER AS rainy_days_count
            FROM daily_rain
            GROUP BY city_name, observation_month, data_type
        )
        SELECT
            dc.city_name,
            dc.state,
            DATE_TRUNC('month', fw.observation_date)::DATE AS observation_month,
            fw.data_type,
            ROUND(AVG(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
            ROUND(MAX(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
            ROUND(MIN(fw.temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
            ROUND(AVG(fw.relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
            ROUND(COALESCE(SUM(fw.precipitation_mm), 0)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
            COALESCE(rd.rainy_days_count, 0)::INTEGER AS rainy_days_count,
            ROUND(AVG(fw.wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
            ROUND(MAX(fw.wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
            COUNT(*)::INTEGER AS observation_count
        FROM gold.fact_weather fw
        INNER JOIN gold.dim_city dc ON fw.city_id = dc.city_id
        LEFT JOIN rainy_days rd
            ON rd.city_name = dc.city_name
           AND rd.observation_month = DATE_TRUNC('month', fw.observation_date)::DATE
           AND rd.data_type = fw.data_type
        WHERE {fb_where}
        GROUP BY dc.city_name, dc.state, DATE_TRUNC('month', fw.observation_date)::DATE, fw.data_type, rd.rainy_days_count
        ORDER BY observation_month ASC, dc.city_name ASC
    """
    df = _read_df(fallback_query, params=params, engine=engine)
    if not df.empty:
        df = df.sort_values(["city_name", "data_type", "observation_month"]).copy()
        df["mom_temp_delta_c"] = (
            df.groupby(["city_name", "data_type"])["avg_temperature_c"].diff().round(2)
        )
        df = df.sort_values(["observation_month", "city_name"]).reset_index(drop=True)
    return df


def fetch_location_comparison_analytics(
    cities: list[str] | None = None,
    data_type: str | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Query dbt gold.mart_location_comparison with Gold city comparison fallback."""
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=cities,
        data_type=data_type,
        start_date=None,
        end_date=None,
        city_col="city_name",
        type_col="data_type",
        date_col="city_name",
    )
    if empty:
        return pd.DataFrame()

    mart_query = f"""
        SELECT
            city_name,
            state,
            latitude,
            longitude,
            data_type,
            avg_temperature_c,
            max_temperature_c,
            min_temperature_c,
            avg_humidity_pct,
            total_precipitation_mm,
            avg_wind_speed_kmh,
            max_wind_speed_kmh,
            days_observed,
            total_observations,
            hottest_city_rank,
            wettest_city_rank,
            windiest_city_rank
        FROM gold.mart_location_comparison
        WHERE {where_sql}
        ORDER BY avg_temperature_c DESC NULLS LAST, city_name ASC
    """
    try:
        df = _read_df(mart_query, params=params, engine=engine)
        if not df.empty:
            return df
    except SQLAlchemyError as exc:
        logger.debug("Falling back from mart_location_comparison: %s", exc)

    fb = fetch_city_comparison(cities=cities, data_type=data_type, engine=engine)
    if fb.empty:
        return fb

    fb = fb.copy()
    fb["data_type"] = data_type if (data_type and data_type != "all") else "all"
    fb["days_observed"] = None
    fb["total_observations"] = fb["record_count"]
    fb["hottest_city_rank"] = fb["avg_temperature_c"].rank(ascending=False, method="min").astype("Int64")
    fb["wettest_city_rank"] = fb["total_precipitation_mm"].rank(ascending=False, method="min").astype("Int64")
    fb["windiest_city_rank"] = fb["avg_wind_speed_kmh"].rank(ascending=False, method="min").astype("Int64")
    return fb


def fetch_pipeline_status_overview(engine: Engine | None = None) -> PipelineStatusOverview:
    """Compute operational pipeline status, ingestion totals, and DQ status from PostgreSQL."""
    target_engine = engine or get_engine()
    with target_engine.connect() as conn:
        exec_row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*)::BIGINT AS total_executions,
                    COUNT(*) FILTER (WHERE status = 'SUCCESS')::BIGINT AS successful_executions,
                    COUNT(*) FILTER (WHERE status = 'FAILED')::BIGINT AS failed_executions,
                    COALESCE(SUM(records_extracted), 0)::BIGINT AS total_records_extracted,
                    COALESCE(SUM(records_loaded), 0)::BIGINT AS total_records_loaded,
                    MAX(COALESCE(finished_at, started_at)) FILTER (WHERE status = 'SUCCESS') AS last_successful_execution
                FROM monitoring.pipeline_execution_logs
                """
            )
        ).mappings().one()

        latest_exec = conn.execute(
            text(
                """
                SELECT status
                FROM monitoring.pipeline_execution_logs
                ORDER BY started_at DESC, execution_id DESC
                LIMIT 1
                """
            )
        ).scalar_one_or_none()

        dq_row = conn.execute(
            text(
                """
                SELECT
                    COUNT(*)::BIGINT AS total_checks,
                    COUNT(*) FILTER (WHERE status = 'PASS')::BIGINT AS pass_checks,
                    COUNT(*) FILTER (WHERE status = 'WARN')::BIGINT AS warn_checks,
                    COUNT(*) FILTER (WHERE status = 'FAIL')::BIGINT AS fail_checks
                FROM monitoring.data_quality_results
                """
            )
        ).mappings().one()

        fact_count = int(
            conn.execute(text("SELECT COUNT(*)::BIGINT FROM gold.fact_weather")).scalar_one()
        )

        # Prefer master public.pipeline_runs if populated (savepoint isolates missing table)
        master_last_success = None
        master_latest_status = None
        master_failed_runs = 0
        master_ingested = 0
        try:
            with conn.begin_nested():
                pr_row = conn.execute(
                    text(
                        """
                        SELECT
                            COUNT(*) FILTER (WHERE status = 'FAILED')::BIGINT AS failed_runs,
                            COALESCE(SUM(records_loaded), 0)::BIGINT AS total_loaded,
                            MAX(COALESCE(finished_at, started_at)) FILTER (WHERE status = 'SUCCESS') AS last_success
                        FROM public.pipeline_runs
                        """
                    )
                ).mappings().one()
                master_latest_status = conn.execute(
                    text(
                        """
                        SELECT status
                        FROM public.pipeline_runs
                        ORDER BY started_at DESC, run_pk DESC
                        LIMIT 1
                        """
                    )
                ).scalar_one_or_none()
                master_failed_runs = int(pr_row["failed_runs"] or 0)
                master_ingested = int(pr_row["total_loaded"] or 0)
                master_last_success = pr_row["last_success"]
        except SQLAlchemyError:
            pass

    dq_total = int(dq_row["total_checks"] or 0)
    dq_pass = int(dq_row["pass_checks"] or 0)
    dq_warn = int(dq_row["warn_checks"] or 0)
    dq_fail = int(dq_row["fail_checks"] or 0)
    dq_pass_rate = round((dq_pass / dq_total) * 100.0, 1) if dq_total > 0 else 0.0

    if dq_total == 0:
        dq_status = "NO_CHECKS"
    elif dq_fail > 0:
        dq_status = "FAIL"
    elif dq_warn > 0:
        dq_status = "WARN"
    else:
        dq_status = "PASS"

    total_exec = int(exec_row["total_executions"] or 0)
    succ_exec = int(exec_row["successful_executions"] or 0)
    failed_exec = max(int(exec_row["failed_executions"] or 0), master_failed_runs)
    ingested_total = max(
        int(exec_row["total_records_loaded"] or 0),
        int(exec_row["total_records_extracted"] or 0),
        master_ingested,
        fact_count,
    )
    last_success = master_last_success or exec_row["last_successful_execution"]
    current_status = str(master_latest_status or latest_exec or "NO_RUNS")

    return PipelineStatusOverview(
        last_successful_execution=last_success,
        current_pipeline_status=current_status,
        total_records_ingested=ingested_total,
        failed_pipeline_executions=failed_exec,
        successful_executions=succ_exec,
        total_executions=total_exec,
        data_quality_status=dq_status,
        dq_pass_rate=dq_pass_rate,
        dq_total_checks=dq_total,
        dq_failed_checks=dq_fail,
    )


def compute_data_freshness_sla(
    latest_extracted_at: datetime | None,
    *,
    max_lag_hours: float | None = None,
    now: datetime | None = None,
) -> tuple[str, float | None, float]:
    """Evaluate data freshness SLA status ('FRESH', 'STALE', or 'NO_DATA') and lag in hours."""
    resolved_max = (
        max_lag_hours
        if max_lag_hours is not None
        else float(os.getenv("DATA_FRESHNESS_MAX_LAG_HOURS", "24.0").strip())
    )
    if latest_extracted_at is None:
        return "NO_DATA", None, resolved_max

    ref_now = now or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    ts = (
        latest_extracted_at
        if latest_extracted_at.tzinfo is not None
        else latest_extracted_at.replace(tzinfo=timezone.utc)
    )
    lag_hours = max(0.0, round((ref_now - ts).total_seconds() / 3600.0, 2))
    status = "FRESH" if lag_hours <= resolved_max else "STALE"
    return status, lag_hours, resolved_max


def fetch_pipeline_runs_table(
    limit: int = 50,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Return master pipeline runs from public.pipeline_runs if available."""
    query = """
        SELECT
            run_id,
            dag_id,
            trigger_source,
            status,
            records_extracted,
            records_processed,
            records_loaded,
            started_at,
            finished_at,
            ROUND(COALESCE(duration_seconds, 0)::NUMERIC, 2)::DOUBLE PRECISION AS duration_seconds,
            error_summary
        FROM public.pipeline_runs
        ORDER BY started_at DESC, run_pk DESC
        LIMIT :limit
    """
    try:
        return _read_df(query, params={"limit": limit}, engine=engine)
    except SQLAlchemyError:
        return pd.DataFrame()


def fetch_ingestion_logs_table(
    limit: int = 100,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Return per-location API & S3 ingestion audit records if available."""
    query = """
        SELECT
            il.ingestion_log_id,
            il.run_id,
            loc.city_name,
            il.endpoint_type,
            il.status,
            il.attempt_count,
            il.http_status,
            il.records_extracted,
            il.records_loaded,
            ROUND(COALESCE(il.duration_ms, 0)::NUMERIC, 1)::DOUBLE PRECISION AS duration_ms,
            il.s3_uri,
            il.logged_at,
            il.error_message
        FROM public.ingestion_logs il
        LEFT JOIN public.locations loc ON il.location_id = loc.location_id
        ORDER BY il.logged_at DESC, il.ingestion_log_id DESC
        LIMIT :limit
    """
    try:
        return _read_df(query, params={"limit": limit}, engine=engine)
    except SQLAlchemyError:
        return pd.DataFrame()
