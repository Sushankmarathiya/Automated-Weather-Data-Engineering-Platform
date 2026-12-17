"""Parameterized SQLAlchemy repository for idempotent UPSERTs and analytical queries."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy import Float, Numeric, cast, desc, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from database.connection import get_session
from database.models import (
    IngestionLog,
    Location,
    PipelineRun,
    WeatherObservation,
    WeatherRaw,
)

logger = logging.getLogger(__name__)


class WeatherWarehouseRepository:
    """High-level transactional repository for DATAFLOW normalized PostgreSQL tables."""

    def __init__(self, engine: Engine | None = None) -> None:
        self.engine = engine

    @staticmethod
    def _clean_slug(city_name: str) -> str:
        return (
            city_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("(", "")
            .replace(")", "")
        )

    def _execute_in_session(self, session: Session | None, fn: Any) -> Any:
        if session is not None:
            return fn(session)
        with get_session(engine=self.engine) as own_session:
            return fn(own_session)

    def upsert_locations(
        self,
        cities: Iterable[dict[str, Any]],
        *,
        session: Session | None = None,
    ) -> dict[str, int]:
        """Idempotently UPSERT canonical locations and return {city_name: location_id}."""
        payloads = [
            {
                "city_name": str(c["city_name"]).strip(),
                "city_slug": str(c.get("city_slug") or self._clean_slug(str(c["city_name"]))),
                "state": str(c.get("state") or "Unknown").strip(),
                "country": str(c.get("country") or "India").strip(),
                "latitude": float(c["latitude"]),
                "longitude": float(c["longitude"]),
                "timezone": str(c.get("timezone") or "Asia/Kolkata").strip(),
                "is_capital": bool(c.get("is_capital", False)),
                "is_active": bool(c.get("is_active", True)),
            }
            for c in cities
        ]
        if not payloads:
            return {}

        def _run(sess: Session) -> dict[str, int]:
            stmt = pg_insert(Location).values(payloads)
            upsert_stmt = stmt.on_conflict_do_update(
                constraint="uq_locations_city_name",
                set_={
                    "city_slug": stmt.excluded.city_slug,
                    "state": stmt.excluded.state,
                    "country": stmt.excluded.country,
                    "latitude": stmt.excluded.latitude,
                    "longitude": stmt.excluded.longitude,
                    "timezone": stmt.excluded.timezone,
                    "is_capital": stmt.excluded.is_capital,
                    "is_active": stmt.excluded.is_active,
                    "updated_at": func.now(),
                },
            ).returning(Location.city_name, Location.location_id)
            rows = sess.execute(upsert_stmt).all()
            return {row.city_name: int(row.location_id) for row in rows}

        return self._execute_in_session(session, _run)

    def upsert_pipeline_run(
        self,
        *,
        run_id: str,
        status: str,
        dag_id: str = "weather_data_pipeline",
        trigger_source: str = "manual",
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        records_extracted: int = 0,
        records_processed: int = 0,
        records_loaded: int = 0,
        error_summary: str | None = None,
        metadata_json: dict[str, Any] | None = None,
        session: Session | None = None,
    ) -> int:
        """Idempotently UPSERT a pipeline_runs header row and return run_pk."""
        now = datetime.now(timezone.utc)
        resolved_start = started_at or now
        duration = (
            max(0.0, (finished_at - resolved_start).total_seconds())
            if finished_at is not None
            else None
        )

        def _run(sess: Session) -> int:
            stmt = pg_insert(PipelineRun).values(
                run_id=run_id,
                dag_id=dag_id,
                trigger_source=trigger_source,
                status=status,
                started_at=resolved_start,
                finished_at=finished_at,
                duration_seconds=duration,
                records_extracted=records_extracted,
                records_processed=records_processed,
                records_loaded=records_loaded,
                error_summary=error_summary,
                metadata_json=metadata_json,
            )
            upsert_stmt = stmt.on_conflict_do_update(
                constraint="uq_pipeline_runs_run_id",
                set_={
                    "status": stmt.excluded.status,
                    "finished_at": stmt.excluded.finished_at,
                    "duration_seconds": stmt.excluded.duration_seconds,
                    "records_extracted": stmt.excluded.records_extracted,
                    "records_processed": stmt.excluded.records_processed,
                    "records_loaded": stmt.excluded.records_loaded,
                    "error_summary": stmt.excluded.error_summary,
                    "metadata_json": stmt.excluded.metadata_json,
                },
            ).returning(PipelineRun.run_pk)
            return int(sess.execute(upsert_stmt).scalar_one())

        return self._execute_in_session(session, _run)

    def upsert_weather_raw(
        self,
        *,
        location_id: int,
        run_id: str,
        endpoint_type: str,
        request_url: str,
        payload: dict[str, Any],
        payload_hash: str,
        record_count: int = 0,
        s3_uri: str | None = None,
        pipeline_run_pk: int | None = None,
        extracted_at: datetime | None = None,
        source_system: str = "open-meteo",
        session: Session | None = None,
    ) -> tuple[int, bool]:
        """Insert a raw API payload idempotently; returns (raw_id, inserted)."""

        def _run(sess: Session) -> tuple[int, bool]:
            stmt = (
                pg_insert(WeatherRaw)
                .values(
                    location_id=location_id,
                    pipeline_run_pk=pipeline_run_pk,
                    run_id=run_id,
                    source_system=source_system,
                    endpoint_type=endpoint_type,
                    request_url=request_url,
                    s3_uri=s3_uri,
                    payload=payload,
                    payload_hash=payload_hash,
                    record_count=record_count,
                    extracted_at=extracted_at or datetime.now(timezone.utc),
                )
                .on_conflict_do_nothing(constraint="uq_weather_raw_loc_endpoint_hash")
                .returning(WeatherRaw.raw_id)
            )
            inserted_id = sess.execute(stmt).scalar_one_or_none()
            if inserted_id is not None:
                return int(inserted_id), True

            existing_id = sess.execute(
                select(WeatherRaw.raw_id).where(
                    WeatherRaw.location_id == location_id,
                    WeatherRaw.endpoint_type == endpoint_type,
                    WeatherRaw.payload_hash == payload_hash,
                )
            ).scalar_one()
            return int(existing_id), False

        return self._execute_in_session(session, _run)

    @staticmethod
    def deduplicate_observation_batch(
        observations: Iterable[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Deduplicate incoming rows on (location_id, observed_at, data_type) keeping newest."""
        deduped: dict[tuple[int, datetime, str], dict[str, Any]] = {}
        for row in observations:
            obs_at = row["observed_at"]
            key = (int(row["location_id"]), obs_at, str(row["data_type"]))
            deduped[key] = {
                **row,
                "observation_date": row.get("observation_date")
                or (obs_at.date() if isinstance(obs_at, datetime) else obs_at),
            }
        return list(deduped.values())

    def bulk_upsert_weather_observations(
        self,
        observations: Iterable[dict[str, Any]],
        *,
        chunk_size: int = 1000,
        session: Session | None = None,
    ) -> int:
        """Deduplicate and chunk-UPSERT hourly observations into weather_observations."""
        cleaned_rows = self.deduplicate_observation_batch(observations)
        if not cleaned_rows:
            return 0

        def _run(sess: Session) -> int:
            total = 0
            for start in range(0, len(cleaned_rows), chunk_size):
                batch = cleaned_rows[start : start + chunk_size]
                stmt = pg_insert(WeatherObservation).values(batch)
                upsert_stmt = stmt.on_conflict_do_update(
                    constraint="uq_weather_obs_loc_time_type",
                    set_={
                        "raw_id": stmt.excluded.raw_id,
                        "pipeline_run_pk": stmt.excluded.pipeline_run_pk,
                        "run_id": stmt.excluded.run_id,
                        "observation_date": stmt.excluded.observation_date,
                        "temperature_c": stmt.excluded.temperature_c,
                        "relative_humidity_pct": stmt.excluded.relative_humidity_pct,
                        "precipitation_mm": stmt.excluded.precipitation_mm,
                        "rain_mm": stmt.excluded.rain_mm,
                        "wind_speed_kmh": stmt.excluded.wind_speed_kmh,
                        "wind_direction_deg": stmt.excluded.wind_direction_deg,
                        "surface_pressure_hpa": stmt.excluded.surface_pressure_hpa,
                        "pressure_msl_hpa": stmt.excluded.pressure_msl_hpa,
                        "weather_code": stmt.excluded.weather_code,
                        "weather_condition": stmt.excluded.weather_condition,
                        "ingested_at": stmt.excluded.ingested_at,
                        "updated_at": func.now(),
                    },
                )
                sess.execute(upsert_stmt)
                total += len(batch)
            return total

        return self._execute_in_session(session, _run)

    def record_ingestion_log(
        self,
        *,
        run_id: str,
        endpoint_type: str,
        status: str,
        location_id: int | None = None,
        pipeline_run_pk: int | None = None,
        attempt_count: int = 1,
        http_status: int | None = None,
        records_extracted: int = 0,
        records_loaded: int = 0,
        duration_ms: float | None = None,
        s3_uri: str | None = None,
        error_message: str | None = None,
        session: Session | None = None,
    ) -> int:
        """Persist a parameterized per-location ingestion log entry."""

        def _run(sess: Session) -> int:
            entry = IngestionLog(
                pipeline_run_pk=pipeline_run_pk,
                location_id=location_id,
                run_id=run_id,
                endpoint_type=endpoint_type,
                status=status,
                attempt_count=attempt_count,
                http_status=http_status,
                records_extracted=records_extracted,
                records_loaded=records_loaded,
                duration_ms=duration_ms,
                s3_uri=s3_uri,
                error_message=error_message,
            )
            sess.add(entry)
            sess.flush()
            return int(entry.ingestion_log_id)

        return self._execute_in_session(session, _run)

    def fetch_daily_location_analytics(
        self,
        *,
        city_names: list[str] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        data_type: str | None = None,
        limit: int = 500,
        session: Session | None = None,
    ) -> list[dict[str, Any]]:
        """Run a parameterized analytical aggregation over normalized weather_observations."""
        stmt = (
            select(
                Location.city_name,
                Location.state,
                WeatherObservation.observation_date,
                WeatherObservation.data_type,
                cast(func.round(cast(func.avg(WeatherObservation.temperature_c), Numeric), 2), Float).label(
                    "avg_temp_c"
                ),
                cast(func.round(cast(func.min(WeatherObservation.temperature_c), Numeric), 2), Float).label(
                    "min_temp_c"
                ),
                cast(func.round(cast(func.max(WeatherObservation.temperature_c), Numeric), 2), Float).label(
                    "max_temp_c"
                ),
                cast(
                    func.round(
                        cast(func.avg(WeatherObservation.relative_humidity_pct), Numeric), 2
                    ),
                    Float,
                ).label("avg_humidity_pct"),
                cast(
                    func.round(cast(func.sum(WeatherObservation.precipitation_mm), Numeric), 2),
                    Float,
                ).label("total_precip_mm"),
                cast(
                    func.round(cast(func.avg(WeatherObservation.wind_speed_kmh), Numeric), 2),
                    Float,
                ).label("avg_wind_speed_kmh"),
                cast(
                    func.round(cast(func.avg(WeatherObservation.pressure_msl_hpa), Numeric), 2),
                    Float,
                ).label("avg_pressure_msl_hpa"),
                func.count(WeatherObservation.observation_id).label("observation_count"),
            )
            .join(Location, WeatherObservation.location_id == Location.location_id)
            .group_by(
                Location.city_name,
                Location.state,
                WeatherObservation.observation_date,
                WeatherObservation.data_type,
            )
            .order_by(desc(WeatherObservation.observation_date), Location.city_name)
            .limit(limit)
        )

        if city_names:
            stmt = stmt.where(Location.city_name.in_(city_names))
        if start_date is not None:
            stmt = stmt.where(WeatherObservation.observation_date >= start_date)
        if end_date is not None:
            stmt = stmt.where(WeatherObservation.observation_date <= end_date)
        if data_type and data_type != "all":
            stmt = stmt.where(WeatherObservation.data_type == data_type)

        def _run(sess: Session) -> list[dict[str, Any]]:
            rows = sess.execute(stmt).mappings().all()
            return [dict(r) for r in rows]

        return self._execute_in_session(session, _run)

    def sync_from_medallion(
        self,
        *,
        run_id: str | None = None,
        session: Session | None = None,
    ) -> dict[str, int]:
        """Idempotently sync Medallion records into normalized relational tables."""

        def _run(sess: Session) -> dict[str, int]:
            has_norm = sess.execute(
                text("SELECT to_regclass('public.weather_observations') IS NOT NULL")
            ).scalar_one()
            if not has_norm:
                return {
                    "locations": 0,
                    "pipeline_runs": 0,
                    "weather_raw": 0,
                    "weather_observations": 0,
                }

            params = {"run_id": run_id}
            loc_res = sess.execute(
                text(
                    """
                    INSERT INTO public.locations (
                        city_name, city_slug, state, country, latitude, longitude, timezone, is_active, created_at, updated_at
                    )
                    SELECT
                        dc.city_name,
                        REPLACE(REPLACE(REPLACE(LOWER(TRIM(dc.city_name)), ' ', '_'), '(', ''), ')', ''),
                        COALESCE(dc.state, 'Unknown'),
                        dc.country,
                        dc.latitude,
                        dc.longitude,
                        dc.timezone,
                        dc.is_active,
                        dc.created_at,
                        dc.updated_at
                    FROM gold.dim_city dc
                    ON CONFLICT (city_name) DO UPDATE SET
                        state = EXCLUDED.state,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        is_active = EXCLUDED.is_active,
                        updated_at = NOW()
                    """
                )
            )
            run_res = sess.execute(
                text(
                    """
                    INSERT INTO public.pipeline_runs (
                        run_id, dag_id, trigger_source, status, started_at, finished_at,
                        duration_seconds, records_extracted, records_processed, records_loaded
                    )
                    SELECT
                        pel.run_id,
                        MAX(pel.dag_id),
                        'airflow',
                        CASE
                            WHEN BOOL_OR(pel.status = 'FAILED') THEN 'FAILED'
                            WHEN BOOL_OR(pel.status IN ('STARTED', 'RUNNING')) THEN 'RUNNING'
                            ELSE 'SUCCESS'
                        END,
                        MIN(pel.started_at),
                        MAX(pel.finished_at),
                        COALESCE(SUM(pel.duration_seconds), 0),
                        COALESCE(MAX(pel.records_extracted), 0),
                        COALESCE(MAX(pel.records_processed), 0),
                        COALESCE(SUM(pel.records_loaded), 0)
                    FROM monitoring.pipeline_execution_logs pel
                    WHERE (:run_id IS NULL OR pel.run_id = :run_id)
                    GROUP BY pel.run_id
                    ON CONFLICT (run_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        finished_at = EXCLUDED.finished_at,
                        duration_seconds = EXCLUDED.duration_seconds,
                        records_extracted = EXCLUDED.records_extracted,
                        records_processed = EXCLUDED.records_processed,
                        records_loaded = EXCLUDED.records_loaded
                    """
                ),
                params,
            )
            raw_res = sess.execute(
                text(
                    """
                    INSERT INTO public.weather_raw (
                        location_id, pipeline_run_pk, run_id, source_system, endpoint_type,
                        request_url, payload, payload_hash, record_count, extracted_at, created_at
                    )
                    SELECT
                        l.location_id,
                        pr.run_pk,
                        b.run_id,
                        b.source_system,
                        b.endpoint_type,
                        b.request_url,
                        b.payload,
                        b.payload_hash,
                        COALESCE(jsonb_array_length(b.payload -> 'hourly' -> 'time'), 0),
                        b.extracted_at,
                        b.created_at
                    FROM bronze.raw_weather_data b
                    INNER JOIN public.locations l ON LOWER(b.city_name) = LOWER(l.city_name)
                    LEFT JOIN public.pipeline_runs pr ON b.run_id = pr.run_id
                    WHERE (:run_id IS NULL OR b.run_id = :run_id)
                    ON CONFLICT (location_id, endpoint_type, payload_hash) DO NOTHING
                    """
                ),
                params,
            )
            obs_res = sess.execute(
                text(
                    """
                    INSERT INTO public.weather_observations (
                        location_id, pipeline_run_pk, run_id, observed_at, observation_date,
                        data_type, temperature_c, relative_humidity_pct, precipitation_mm,
                        wind_speed_kmh, weather_code, ingested_at, updated_at
                    )
                    SELECT
                        l.location_id,
                        pr.run_pk,
                        s.run_id,
                        s.observed_at,
                        (s.observed_at AT TIME ZONE 'UTC')::DATE,
                        s.data_type,
                        s.temperature_c,
                        s.relative_humidity_pct,
                        s.precipitation_mm,
                        s.wind_speed_kmh,
                        s.weather_code,
                        s.ingested_at,
                        s.updated_at
                    FROM silver.stg_weather s
                    INNER JOIN public.locations l ON LOWER(s.city_name) = LOWER(l.city_name)
                    LEFT JOIN public.pipeline_runs pr ON s.run_id = pr.run_id
                    WHERE (:run_id IS NULL OR s.run_id = :run_id)
                    ON CONFLICT (location_id, observed_at, data_type) DO UPDATE SET
                        run_id = EXCLUDED.run_id,
                        temperature_c = EXCLUDED.temperature_c,
                        relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                        precipitation_mm = EXCLUDED.precipitation_mm,
                        wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                        weather_code = EXCLUDED.weather_code,
                        ingested_at = EXCLUDED.ingested_at,
                        updated_at = NOW()
                    """
                ),
                params,
            )
            return {
                "locations": int(loc_res.rowcount or 0),
                "pipeline_runs": int(run_res.rowcount or 0),
                "weather_raw": int(raw_res.rowcount or 0),
                "weather_observations": int(obs_res.rowcount or 0),
            }

        return self._execute_in_session(session, _run)
