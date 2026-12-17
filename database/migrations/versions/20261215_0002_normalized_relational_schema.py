"""Create normalized relational tables, indexes, and backfill existing Medallion data.

Revision ID: 20261215_0002
Revises: 20261215_0001
Create Date: 2026-12-15 21:20:00+00:00
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261215_0002"
down_revision: Union[str, Sequence[str], None] = "20261215_0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Normalized `locations` table
    op.create_table(
        "locations",
        sa.Column("location_id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("city_name", sa.String(length=100), nullable=False),
        sa.Column("city_slug", sa.String(length=100), nullable=False),
        sa.Column("state", sa.String(length=100), nullable=False),
        sa.Column("country", sa.String(length=100), server_default="India", nullable=False),
        sa.Column("latitude", sa.Float(), nullable=False),
        sa.Column("longitude", sa.Float(), nullable=False),
        sa.Column("timezone", sa.String(length=64), server_default="Asia/Kolkata", nullable=False),
        sa.Column("is_capital", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.CheckConstraint("latitude BETWEEN -90 AND 90", name="ck_locations_latitude_range"),
        sa.CheckConstraint("longitude BETWEEN -180 AND 180", name="ck_locations_longitude_range"),
        sa.PrimaryKeyConstraint("location_id", name="pk_locations"),
        sa.UniqueConstraint("city_name", name="uq_locations_city_name"),
        sa.UniqueConstraint("city_slug", name="uq_locations_city_slug"),
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_locations_state_active",
        "locations",
        ["state", "is_active"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )

    # 2. Normalized `pipeline_runs` table
    op.create_table(
        "pipeline_runs",
        sa.Column("run_pk", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("run_id", sa.String(length=64), nullable=False),
        sa.Column("dag_id", sa.String(length=100), server_default="weather_data_pipeline", nullable=False),
        sa.Column("trigger_source", sa.String(length=32), server_default="manual", nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_seconds", sa.Float(), nullable=True),
        sa.Column("records_extracted", sa.Integer(), server_default="0", nullable=False),
        sa.Column("records_processed", sa.Integer(), server_default="0", nullable=False),
        sa.Column("records_loaded", sa.Integer(), server_default="0", nullable=False),
        sa.Column("error_summary", sa.Text(), nullable=True),
        sa.Column("metadata_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.CheckConstraint(
            "status IN ('STARTED', 'RUNNING', 'SUCCESS', 'FAILED', 'PARTIAL')",
            name="ck_pipeline_runs_status_valid",
        ),
        sa.CheckConstraint("records_extracted >= 0", name="ck_pipeline_runs_records_extracted_nonneg"),
        sa.CheckConstraint("records_processed >= 0", name="ck_pipeline_runs_records_processed_nonneg"),
        sa.CheckConstraint("records_loaded >= 0", name="ck_pipeline_runs_records_loaded_nonneg"),
        sa.CheckConstraint(
            "duration_seconds IS NULL OR duration_seconds >= 0",
            name="ck_pipeline_runs_duration_nonneg",
        ),
        sa.PrimaryKeyConstraint("run_pk", name="pk_pipeline_runs"),
        sa.UniqueConstraint("run_id", name="uq_pipeline_runs_run_id"),
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_pipeline_runs_status_started",
        "pipeline_runs",
        ["status", "started_at"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_pipeline_runs_dag_started",
        "pipeline_runs",
        ["dag_id", "started_at"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )

    # 3. Normalized `weather_raw` table
    op.create_table(
        "weather_raw",
        sa.Column("raw_id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("location_id", sa.Integer(), nullable=False),
        sa.Column("pipeline_run_pk", sa.BigInteger(), nullable=True),
        sa.Column("run_id", sa.String(length=64), nullable=False),
        sa.Column("source_system", sa.String(length=50), server_default="open-meteo", nullable=False),
        sa.Column("endpoint_type", sa.String(length=20), nullable=False),
        sa.Column("request_url", sa.Text(), nullable=False),
        sa.Column("s3_uri", sa.Text(), nullable=True),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("record_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("extracted_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.CheckConstraint("endpoint_type IN ('forecast', 'archive')", name="ck_weather_raw_endpoint_type_valid"),
        sa.CheckConstraint("record_count >= 0", name="ck_weather_raw_record_count_nonneg"),
        sa.ForeignKeyConstraint(["location_id"], ["public.locations.location_id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["pipeline_run_pk"], ["public.pipeline_runs.run_pk"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("raw_id", name="pk_weather_raw"),
        sa.UniqueConstraint(
            "location_id", "endpoint_type", "payload_hash", name="uq_weather_raw_loc_endpoint_hash"
        ),
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_raw_loc_endpoint_latest",
        "weather_raw",
        ["location_id", "endpoint_type", "extracted_at", "raw_id"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_raw_run_id",
        "weather_raw",
        ["run_id"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )

    # 4. Normalized `weather_observations` table
    op.create_table(
        "weather_observations",
        sa.Column("observation_id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("location_id", sa.Integer(), nullable=False),
        sa.Column("raw_id", sa.BigInteger(), nullable=True),
        sa.Column("pipeline_run_pk", sa.BigInteger(), nullable=True),
        sa.Column("run_id", sa.String(length=64), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("observation_date", sa.Date(), nullable=False),
        sa.Column("data_type", sa.String(length=20), nullable=False),
        sa.Column("temperature_c", sa.Float(), nullable=True),
        sa.Column("relative_humidity_pct", sa.Float(), nullable=True),
        sa.Column("precipitation_mm", sa.Float(), nullable=True),
        sa.Column("rain_mm", sa.Float(), nullable=True),
        sa.Column("wind_speed_kmh", sa.Float(), nullable=True),
        sa.Column("wind_direction_deg", sa.Float(), nullable=True),
        sa.Column("surface_pressure_hpa", sa.Float(), nullable=True),
        sa.Column("pressure_msl_hpa", sa.Float(), nullable=True),
        sa.Column("weather_code", sa.Integer(), nullable=True),
        sa.Column("weather_condition", sa.String(length=64), nullable=True),
        sa.Column("ingested_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.CheckConstraint("data_type IN ('forecast', 'archive')", name="ck_weather_obs_data_type_valid"),
        sa.CheckConstraint(
            "temperature_c IS NULL OR temperature_c BETWEEN -90 AND 65",
            name="ck_weather_obs_temperature_range",
        ),
        sa.CheckConstraint(
            "relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0 AND 100",
            name="ck_weather_obs_humidity_range",
        ),
        sa.CheckConstraint(
            "precipitation_mm IS NULL OR precipitation_mm >= 0",
            name="ck_weather_obs_precipitation_nonneg",
        ),
        sa.CheckConstraint("rain_mm IS NULL OR rain_mm >= 0", name="ck_weather_obs_rain_nonneg"),
        sa.CheckConstraint(
            "wind_speed_kmh IS NULL OR wind_speed_kmh >= 0",
            name="ck_weather_obs_wind_speed_nonneg",
        ),
        sa.CheckConstraint(
            "wind_direction_deg IS NULL OR wind_direction_deg BETWEEN 0 AND 360",
            name="ck_weather_obs_wind_direction_range",
        ),
        sa.CheckConstraint(
            "surface_pressure_hpa IS NULL OR surface_pressure_hpa BETWEEN 300 AND 1100",
            name="ck_weather_obs_surface_pressure_range",
        ),
        sa.CheckConstraint(
            "pressure_msl_hpa IS NULL OR pressure_msl_hpa BETWEEN 300 AND 1100",
            name="ck_weather_obs_pressure_msl_range",
        ),
        sa.CheckConstraint(
            "weather_code IS NULL OR weather_code >= 0",
            name="ck_weather_obs_weather_code_nonneg",
        ),
        sa.ForeignKeyConstraint(["location_id"], ["public.locations.location_id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["raw_id"], ["public.weather_raw.raw_id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["pipeline_run_pk"], ["public.pipeline_runs.run_pk"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("observation_id", name="pk_weather_observations"),
        sa.UniqueConstraint(
            "location_id", "observed_at", "data_type", name="uq_weather_obs_loc_time_type"
        ),
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_obs_loc_date_type",
        "weather_observations",
        ["location_id", "observation_date", "data_type"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_obs_observed_at",
        "weather_observations",
        ["observed_at"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_obs_run_id",
        "weather_observations",
        ["run_id"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_weather_obs_date_code",
        "weather_observations",
        ["observation_date", "weather_code"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )

    # 5. Normalized `ingestion_logs` table
    op.create_table(
        "ingestion_logs",
        sa.Column("ingestion_log_id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("pipeline_run_pk", sa.BigInteger(), nullable=True),
        sa.Column("location_id", sa.Integer(), nullable=True),
        sa.Column("run_id", sa.String(length=64), nullable=False),
        sa.Column("endpoint_type", sa.String(length=20), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default="1", nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("records_extracted", sa.Integer(), server_default="0", nullable=False),
        sa.Column("records_loaded", sa.Integer(), server_default="0", nullable=False),
        sa.Column("duration_ms", sa.Float(), nullable=True),
        sa.Column("s3_uri", sa.Text(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("logged_at", sa.DateTime(timezone=True), server_default=sa.text("NOW()"), nullable=False),
        sa.CheckConstraint("endpoint_type IN ('forecast', 'archive')", name="ck_ingestion_logs_endpoint_valid"),
        sa.CheckConstraint(
            "status IN ('SUCCESS', 'DEDUPLICATED', 'FAILED', 'FALLBACK_LOCAL')",
            name="ck_ingestion_logs_status_valid",
        ),
        sa.CheckConstraint("attempt_count >= 1", name="ck_ingestion_logs_attempt_pos"),
        sa.CheckConstraint("records_extracted >= 0", name="ck_ingestion_logs_extracted_nonneg"),
        sa.CheckConstraint("records_loaded >= 0", name="ck_ingestion_logs_loaded_nonneg"),
        sa.CheckConstraint(
            "duration_ms IS NULL OR duration_ms >= 0", name="ck_ingestion_logs_duration_nonneg"
        ),
        sa.ForeignKeyConstraint(["pipeline_run_pk"], ["public.pipeline_runs.run_pk"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["location_id"], ["public.locations.location_id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("ingestion_log_id", name="pk_ingestion_logs"),
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_ingestion_logs_run_logged",
        "ingestion_logs",
        ["run_id", "logged_at"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )
    op.create_index(
        "ix_ingestion_logs_loc_status",
        "ingestion_logs",
        ["location_id", "status", "logged_at"],
        unique=False,
        schema="public",
        if_not_exists=True,
    )

    # 6. Add high-value covering indexes on existing Medallion tables (non-destructive)
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_raw_weather_city_endpoint_latest
            ON bronze.raw_weather_data (city_name, endpoint_type, extracted_at DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_stg_weather_city_type_observed
            ON silver.stg_weather (city_name, data_type, observed_at DESC);
        CREATE INDEX IF NOT EXISTS idx_fact_weather_type_date_city
            ON gold.fact_weather (data_type, observation_date DESC, city_id);
        """
    )

    # 7. Non-destructively backfill existing Medallion data into normalized relational tables
    op.execute(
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
        ON CONFLICT (city_name) DO NOTHING;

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
        GROUP BY pel.run_id
        ON CONFLICT (run_id) DO NOTHING;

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
        ON CONFLICT (location_id, endpoint_type, payload_hash) DO NOTHING;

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
        ON CONFLICT (location_id, observed_at, data_type) DO NOTHING;
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP INDEX IF EXISTS gold.idx_fact_weather_type_date_city;
        DROP INDEX IF EXISTS silver.idx_stg_weather_city_type_observed;
        DROP INDEX IF EXISTS bronze.idx_raw_weather_city_endpoint_latest;
        """
    )
    op.drop_index("ix_ingestion_logs_loc_status", table_name="ingestion_logs", schema="public")
    op.drop_index("ix_ingestion_logs_run_logged", table_name="ingestion_logs", schema="public")
    op.drop_table("ingestion_logs", schema="public")

    op.drop_index("ix_weather_obs_date_code", table_name="weather_observations", schema="public")
    op.drop_index("ix_weather_obs_run_id", table_name="weather_observations", schema="public")
    op.drop_index("ix_weather_obs_observed_at", table_name="weather_observations", schema="public")
    op.drop_index("ix_weather_obs_loc_date_type", table_name="weather_observations", schema="public")
    op.drop_table("weather_observations", schema="public")

    op.drop_index("ix_weather_raw_run_id", table_name="weather_raw", schema="public")
    op.drop_index("ix_weather_raw_loc_endpoint_latest", table_name="weather_raw", schema="public")
    op.drop_table("weather_raw", schema="public")

    op.drop_index("ix_pipeline_runs_dag_started", table_name="pipeline_runs", schema="public")
    op.drop_index("ix_pipeline_runs_status_started", table_name="pipeline_runs", schema="public")
    op.drop_table("pipeline_runs", schema="public")

    op.drop_index("ix_locations_state_active", table_name="locations", schema="public")
    op.drop_table("locations", schema="public")
