"""Normalized SQLAlchemy 2.0 ORM models for the DATAFLOW PostgreSQL database."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

NAMING_CONVENTION: dict[str, str] = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Declarative base with deterministic constraint naming for Alembic migrations."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class Location(Base):
    """Normalized geographic dimension table storing tracked Indian cities."""

    __tablename__ = "locations"
    __table_args__ = (
        UniqueConstraint("city_name", name="uq_locations_city_name"),
        UniqueConstraint("city_slug", name="uq_locations_city_slug"),
        CheckConstraint("latitude BETWEEN -90 AND 90", name="latitude_range"),
        CheckConstraint("longitude BETWEEN -180 AND 180", name="longitude_range"),
        Index("ix_locations_state_active", "state", "is_active"),
        {"schema": "public"},
    )

    location_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    city_name: Mapped[str] = mapped_column(String(100), nullable=False)
    city_slug: Mapped[str] = mapped_column(String(100), nullable=False)
    state: Mapped[str] = mapped_column(String(100), nullable=False)
    country: Mapped[str] = mapped_column(String(100), nullable=False, server_default="India")
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False, server_default="Asia/Kolkata")
    is_capital: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="true")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    raw_payloads: Mapped[list[WeatherRaw]] = relationship(
        back_populates="location", passive_deletes=True
    )
    observations: Mapped[list[WeatherObservation]] = relationship(
        back_populates="location", passive_deletes=True
    )
    ingestion_logs: Mapped[list[IngestionLog]] = relationship(
        back_populates="location", passive_deletes=True
    )


class PipelineRun(Base):
    """Master pipeline run lifecycle and aggregated execution telemetry."""

    __tablename__ = "pipeline_runs"
    __table_args__ = (
        UniqueConstraint("run_id", name="uq_pipeline_runs_run_id"),
        CheckConstraint(
            "status IN ('STARTED', 'RUNNING', 'SUCCESS', 'FAILED', 'PARTIAL')",
            name="status_valid",
        ),
        CheckConstraint("records_extracted >= 0", name="records_extracted_nonneg"),
        CheckConstraint("records_processed >= 0", name="records_processed_nonneg"),
        CheckConstraint("records_loaded >= 0", name="records_loaded_nonneg"),
        CheckConstraint(
            "duration_seconds IS NULL OR duration_seconds >= 0", name="duration_nonneg"
        ),
        Index("ix_pipeline_runs_status_started", "status", "started_at"),
        Index("ix_pipeline_runs_dag_started", "dag_id", "started_at"),
        {"schema": "public"},
    )

    run_pk: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    dag_id: Mapped[str] = mapped_column(
        String(100), nullable=False, server_default="weather_data_pipeline"
    )
    trigger_source: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="manual"
    )
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    duration_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    records_extracted: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    records_processed: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    records_loaded: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)

    raw_payloads: Mapped[list[WeatherRaw]] = relationship(
        back_populates="pipeline_run", passive_deletes=True
    )
    observations: Mapped[list[WeatherObservation]] = relationship(
        back_populates="pipeline_run", passive_deletes=True
    )
    ingestion_logs: Mapped[list[IngestionLog]] = relationship(
        back_populates="pipeline_run", passive_deletes=True
    )


class WeatherRaw(Base):
    """Normalized immutable raw API payload registry deduplicated by content hash."""

    __tablename__ = "weather_raw"
    __table_args__ = (
        UniqueConstraint(
            "location_id",
            "endpoint_type",
            "payload_hash",
            name="uq_weather_raw_loc_endpoint_hash",
        ),
        CheckConstraint(
            "endpoint_type IN ('forecast', 'archive')", name="endpoint_type_valid"
        ),
        CheckConstraint("record_count >= 0", name="record_count_nonneg"),
        Index(
            "ix_weather_raw_loc_endpoint_latest",
            "location_id",
            "endpoint_type",
            "extracted_at",
            "raw_id",
        ),
        Index("ix_weather_raw_run_id", "run_id"),
        {"schema": "public"},
    )

    raw_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    location_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("public.locations.location_id", ondelete="RESTRICT"),
        nullable=False,
    )
    pipeline_run_pk: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("public.pipeline_runs.run_pk", ondelete="SET NULL"),
        nullable=True,
    )
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_system: Mapped[str] = mapped_column(
        String(50), nullable=False, server_default="open-meteo"
    )
    endpoint_type: Mapped[str] = mapped_column(String(20), nullable=False)
    request_url: Mapped[str] = mapped_column(Text, nullable=False)
    s3_uri: Mapped[str | None] = mapped_column(Text, nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    record_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    extracted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    location: Mapped[Location] = relationship(back_populates="raw_payloads")
    pipeline_run: Mapped[PipelineRun | None] = relationship(back_populates="raw_payloads")
    observations: Mapped[list[WeatherObservation]] = relationship(
        back_populates="raw_payload", passive_deletes=True
    )


class WeatherObservation(Base):
    """Normalized cleaned hourly weather fact table with composite natural uniqueness."""

    __tablename__ = "weather_observations"
    __table_args__ = (
        UniqueConstraint(
            "location_id",
            "observed_at",
            "data_type",
            name="uq_weather_obs_loc_time_type",
        ),
        CheckConstraint("data_type IN ('forecast', 'archive')", name="data_type_valid"),
        CheckConstraint(
            "temperature_c IS NULL OR temperature_c BETWEEN -90 AND 65",
            name="temperature_range",
        ),
        CheckConstraint(
            "relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0 AND 100",
            name="humidity_range",
        ),
        CheckConstraint(
            "precipitation_mm IS NULL OR precipitation_mm >= 0",
            name="precipitation_nonneg",
        ),
        CheckConstraint("rain_mm IS NULL OR rain_mm >= 0", name="rain_nonneg"),
        CheckConstraint(
            "wind_speed_kmh IS NULL OR wind_speed_kmh >= 0", name="wind_speed_nonneg"
        ),
        CheckConstraint(
            "wind_direction_deg IS NULL OR wind_direction_deg BETWEEN 0 AND 360",
            name="wind_direction_range",
        ),
        CheckConstraint(
            "surface_pressure_hpa IS NULL OR surface_pressure_hpa BETWEEN 300 AND 1100",
            name="surface_pressure_range",
        ),
        CheckConstraint(
            "pressure_msl_hpa IS NULL OR pressure_msl_hpa BETWEEN 300 AND 1100",
            name="pressure_msl_range",
        ),
        CheckConstraint(
            "weather_code IS NULL OR weather_code >= 0", name="weather_code_nonneg"
        ),
        Index(
            "ix_weather_obs_loc_date_type",
            "location_id",
            "observation_date",
            "data_type",
        ),
        Index("ix_weather_obs_observed_at", "observed_at"),
        Index("ix_weather_obs_run_id", "run_id"),
        Index("ix_weather_obs_date_code", "observation_date", "weather_code"),
        {"schema": "public"},
    )

    observation_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    location_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("public.locations.location_id", ondelete="RESTRICT"),
        nullable=False,
    )
    raw_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("public.weather_raw.raw_id", ondelete="SET NULL"),
        nullable=True,
    )
    pipeline_run_pk: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("public.pipeline_runs.run_pk", ondelete="SET NULL"),
        nullable=True,
    )
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    observation_date: Mapped[date] = mapped_column(Date, nullable=False)
    data_type: Mapped[str] = mapped_column(String(20), nullable=False)
    temperature_c: Mapped[float | None] = mapped_column(Float, nullable=True)
    relative_humidity_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    precipitation_mm: Mapped[float | None] = mapped_column(Float, nullable=True)
    rain_mm: Mapped[float | None] = mapped_column(Float, nullable=True)
    wind_speed_kmh: Mapped[float | None] = mapped_column(Float, nullable=True)
    wind_direction_deg: Mapped[float | None] = mapped_column(Float, nullable=True)
    surface_pressure_hpa: Mapped[float | None] = mapped_column(Float, nullable=True)
    pressure_msl_hpa: Mapped[float | None] = mapped_column(Float, nullable=True)
    weather_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    weather_condition: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    location: Mapped[Location] = relationship(back_populates="observations")
    raw_payload: Mapped[WeatherRaw | None] = relationship(back_populates="observations")
    pipeline_run: Mapped[PipelineRun | None] = relationship(back_populates="observations")


class IngestionLog(Base):
    """Per-location API extraction & S3/PostgreSQL persistence audit trail."""

    __tablename__ = "ingestion_logs"
    __table_args__ = (
        CheckConstraint(
            "endpoint_type IN ('forecast', 'archive')", name="endpoint_type_valid"
        ),
        CheckConstraint(
            "status IN ('SUCCESS', 'DEDUPLICATED', 'FAILED', 'FALLBACK_LOCAL')",
            name="status_valid",
        ),
        CheckConstraint("attempt_count >= 1", name="attempt_count_pos"),
        CheckConstraint("records_extracted >= 0", name="records_extracted_nonneg"),
        CheckConstraint("records_loaded >= 0", name="records_loaded_nonneg"),
        CheckConstraint("duration_ms IS NULL OR duration_ms >= 0", name="duration_ms_nonneg"),
        Index("ix_ingestion_logs_run_logged", "run_id", "logged_at"),
        Index("ix_ingestion_logs_loc_status", "location_id", "status", "logged_at"),
        {"schema": "public"},
    )

    ingestion_log_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=True
    )
    pipeline_run_pk: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("public.pipeline_runs.run_pk", ondelete="SET NULL"),
        nullable=True,
    )
    location_id: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("public.locations.location_id", ondelete="SET NULL"),
        nullable=True,
    )
    run_id: Mapped[str] = mapped_column(String(64), nullable=False)
    endpoint_type: Mapped[str] = mapped_column(String(20), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="1")
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    records_extracted: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    records_loaded: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    duration_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    s3_uri: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    logged_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    pipeline_run: Mapped[PipelineRun | None] = relationship(back_populates="ingestion_logs")
    location: Mapped[Location | None] = relationship(back_populates="ingestion_logs")
