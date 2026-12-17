-- ==============================================================================
-- DATAFLOW — PostgreSQL Data Warehouse Schema
-- ==============================================================================
-- Implements a Medallion Architecture across dedicated schemas:
--   * bronze     : Immutable raw API payloads & extraction metadata
--   * silver     : Cleaned, deduplicated, validated staging records
--   * gold       : Dimensional model (dim_city, fact_weather) & summaries
--   * monitoring : Pipeline execution telemetry & data quality audit results
--
-- This script is idempotent and safe to re-run repeatedly.
-- ==============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS monitoring;

-- ==============================================================================
-- BRONZE LAYER
-- ==============================================================================

CREATE TABLE IF NOT EXISTS bronze.raw_weather_data (
    id              BIGSERIAL PRIMARY KEY,
    run_id          VARCHAR(64) NOT NULL,
    city_name       VARCHAR(100) NOT NULL,
    source_system   VARCHAR(50) NOT NULL DEFAULT 'open-meteo',
    endpoint_type   VARCHAR(20) NOT NULL CHECK (endpoint_type IN ('forecast', 'archive')),
    request_url     TEXT NOT NULL,
    latitude        DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude       DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    payload         JSONB NOT NULL,
    payload_hash    VARCHAR(64) NOT NULL,
    extracted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_weather_payload_hash UNIQUE (city_name, endpoint_type, payload_hash)
);

CREATE INDEX IF NOT EXISTS idx_raw_weather_city_extracted
    ON bronze.raw_weather_data (city_name, extracted_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_weather_run_id
    ON bronze.raw_weather_data (run_id);

-- ==============================================================================
-- SILVER LAYER
-- ==============================================================================

CREATE TABLE IF NOT EXISTS silver.stg_weather (
    stg_id                  BIGSERIAL PRIMARY KEY,
    raw_id                  BIGINT REFERENCES bronze.raw_weather_data (id) ON DELETE SET NULL,
    run_id                  VARCHAR(64) NOT NULL,
    city_name               VARCHAR(100) NOT NULL,
    latitude                DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude               DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    observed_at             TIMESTAMPTZ NOT NULL,
    temperature_c           DOUBLE PRECISION CHECK (temperature_c IS NULL OR temperature_c BETWEEN -90 AND 65),
    relative_humidity_pct   DOUBLE PRECISION CHECK (relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm        DOUBLE PRECISION CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0),
    wind_speed_kmh          DOUBLE PRECISION CHECK (wind_speed_kmh IS NULL OR wind_speed_kmh >= 0),
    weather_code            INTEGER CHECK (weather_code IS NULL OR weather_code >= 0),
    data_type               VARCHAR(20) NOT NULL CHECK (data_type IN ('forecast', 'archive')),
    ingested_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_stg_weather_city_time_type UNIQUE (city_name, observed_at, data_type)
);

CREATE INDEX IF NOT EXISTS idx_stg_weather_observed_at
    ON silver.stg_weather (observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_stg_weather_city_observed
    ON silver.stg_weather (city_name, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_stg_weather_run_id
    ON silver.stg_weather (run_id);

-- ==============================================================================
-- GOLD LAYER (Dimensional & Summary Tables)
-- ==============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_city (
    city_id     SERIAL PRIMARY KEY,
    city_name   VARCHAR(100) NOT NULL UNIQUE,
    country     VARCHAR(100) NOT NULL DEFAULT 'India',
    state       VARCHAR(100),
    latitude    DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude   DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    timezone    VARCHAR(64) NOT NULL DEFAULT 'Asia/Kolkata',
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Migrate legacy 'Bangalore' naming to canonical 'Bengaluru' safely if present
UPDATE gold.dim_city
SET city_name = 'Bengaluru', updated_at = NOW()
WHERE city_name = 'Bangalore'
  AND NOT EXISTS (SELECT 1 FROM gold.dim_city WHERE city_name = 'Bengaluru');

UPDATE silver.stg_weather
SET city_name = 'Bengaluru', updated_at = NOW()
WHERE city_name = 'Bangalore'
  AND NOT EXISTS (
      SELECT 1 FROM silver.stg_weather s2
      WHERE s2.city_name = 'Bengaluru'
        AND s2.observed_at = silver.stg_weather.observed_at
        AND s2.data_type = silver.stg_weather.data_type
  );

DELETE FROM silver.stg_weather WHERE city_name = 'Bangalore';

DELETE FROM bronze.raw_weather_data
WHERE city_name = 'Bangalore'
  AND EXISTS (SELECT 1 FROM bronze.raw_weather_data b2 WHERE b2.city_name = 'Bengaluru');

UPDATE bronze.raw_weather_data
SET city_name = 'Bengaluru'
WHERE city_name = 'Bangalore';

-- Seed core tracked Indian metro cities idempotently (full 238-city catalog synced by initialize_schema)
INSERT INTO gold.dim_city (city_name, country, state, latitude, longitude, timezone)
VALUES
    ('Delhi',     'India', 'Delhi (NCT)',  28.6519, 77.2315, 'Asia/Kolkata'),
    ('Mumbai',    'India', 'Maharashtra',  19.0728, 72.8826, 'Asia/Kolkata'),
    ('Bengaluru', 'India', 'Karnataka',    12.9719, 77.5937, 'Asia/Kolkata'),
    ('Chennai',   'India', 'Tamil Nadu',   13.0878, 80.2785, 'Asia/Kolkata'),
    ('Hyderabad', 'India', 'Telangana',    17.3840, 78.4564, 'Asia/Kolkata'),
    ('Kolkata',   'India', 'West Bengal',  22.5626, 88.3630, 'Asia/Kolkata')
ON CONFLICT (city_name) DO UPDATE SET
    country    = EXCLUDED.country,
    state      = EXCLUDED.state,
    latitude   = EXCLUDED.latitude,
    longitude  = EXCLUDED.longitude,
    timezone   = EXCLUDED.timezone,
    updated_at = NOW();

CREATE TABLE IF NOT EXISTS gold.fact_weather (
    weather_id              BIGSERIAL PRIMARY KEY,
    city_id                 INTEGER NOT NULL REFERENCES gold.dim_city (city_id) ON DELETE RESTRICT,
    observed_at             TIMESTAMPTZ NOT NULL,
    observation_date        DATE NOT NULL,
    temperature_c           DOUBLE PRECISION CHECK (temperature_c IS NULL OR temperature_c BETWEEN -90 AND 65),
    relative_humidity_pct   DOUBLE PRECISION CHECK (relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm        DOUBLE PRECISION CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0),
    wind_speed_kmh          DOUBLE PRECISION CHECK (wind_speed_kmh IS NULL OR wind_speed_kmh >= 0),
    weather_code            INTEGER CHECK (weather_code IS NULL OR weather_code >= 0),
    data_type               VARCHAR(20) NOT NULL CHECK (data_type IN ('forecast', 'archive')),
    run_id                  VARCHAR(64) NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_weather_city_time_type UNIQUE (city_id, observed_at, data_type)
);

CREATE INDEX IF NOT EXISTS idx_fact_weather_city_date
    ON gold.fact_weather (city_id, observation_date DESC);

CREATE INDEX IF NOT EXISTS idx_fact_weather_observed_at
    ON gold.fact_weather (observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_fact_weather_run_id
    ON gold.fact_weather (run_id);

CREATE TABLE IF NOT EXISTS gold.daily_weather_summary (
    summary_id              BIGSERIAL PRIMARY KEY,
    city_id                 INTEGER NOT NULL REFERENCES gold.dim_city (city_id) ON DELETE RESTRICT,
    summary_date            DATE NOT NULL,
    avg_temperature_c       DOUBLE PRECISION,
    min_temperature_c       DOUBLE PRECISION,
    max_temperature_c       DOUBLE PRECISION,
    avg_humidity_pct        DOUBLE PRECISION CHECK (avg_humidity_pct IS NULL OR avg_humidity_pct BETWEEN 0 AND 100),
    total_precipitation_mm  DOUBLE PRECISION CHECK (total_precipitation_mm IS NULL OR total_precipitation_mm >= 0),
    avg_wind_speed_kmh      DOUBLE PRECISION CHECK (avg_wind_speed_kmh IS NULL OR avg_wind_speed_kmh >= 0),
    max_wind_speed_kmh      DOUBLE PRECISION CHECK (max_wind_speed_kmh IS NULL OR max_wind_speed_kmh >= 0),
    record_count            INTEGER NOT NULL DEFAULT 0 CHECK (record_count >= 0),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_daily_summary_city_date UNIQUE (city_id, summary_date)
);

CREATE INDEX IF NOT EXISTS idx_daily_summary_date
    ON gold.daily_weather_summary (summary_date DESC);

-- ==============================================================================
-- MONITORING & DATA QUALITY LAYER
-- ==============================================================================

CREATE TABLE IF NOT EXISTS monitoring.pipeline_execution_logs (
    execution_id        BIGSERIAL PRIMARY KEY,
    run_id              VARCHAR(64) NOT NULL,
    dag_id              VARCHAR(100) NOT NULL DEFAULT 'weather_data_pipeline',
    task_name           VARCHAR(100) NOT NULL,
    status              VARCHAR(20) NOT NULL CHECK (status IN ('STARTED', 'RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    records_extracted   INTEGER NOT NULL DEFAULT 0 CHECK (records_extracted >= 0),
    records_processed   INTEGER NOT NULL DEFAULT 0 CHECK (records_processed >= 0),
    records_loaded      INTEGER NOT NULL DEFAULT 0 CHECK (records_loaded >= 0),
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ,
    duration_seconds    DOUBLE PRECISION CHECK (duration_seconds IS NULL OR duration_seconds >= 0),
    error_message       TEXT,
    metadata            JSONB
);

CREATE INDEX IF NOT EXISTS idx_pipeline_logs_run_task
    ON monitoring.pipeline_execution_logs (run_id, task_name);

CREATE INDEX IF NOT EXISTS idx_pipeline_logs_started_at
    ON monitoring.pipeline_execution_logs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_logs_status
    ON monitoring.pipeline_execution_logs (status);

CREATE TABLE IF NOT EXISTS monitoring.data_quality_results (
    dq_id           BIGSERIAL PRIMARY KEY,
    run_id          VARCHAR(64) NOT NULL,
    check_name      VARCHAR(150) NOT NULL,
    table_name      VARCHAR(150) NOT NULL,
    layer           VARCHAR(20) NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
    status          VARCHAR(20) NOT NULL CHECK (status IN ('PASS', 'FAIL', 'WARN')),
    records_checked INTEGER NOT NULL DEFAULT 0 CHECK (records_checked >= 0),
    records_failed  INTEGER NOT NULL DEFAULT 0 CHECK (records_failed >= 0),
    details         JSONB,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dq_results_run_id
    ON monitoring.data_quality_results (run_id, checked_at DESC);

CREATE INDEX IF NOT EXISTS idx_dq_results_status
    ON monitoring.data_quality_results (status);

-- ==============================================================================
-- LEAST-PRIVILEGE ANALYTICS / BI READ-ONLY ROLE
-- ==============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dataflow_readonly') THEN
        CREATE ROLE dataflow_readonly NOLOGIN;
    END IF;
    GRANT USAGE ON SCHEMA gold, monitoring TO dataflow_readonly;
    GRANT SELECT ON ALL TABLES IN SCHEMA gold TO dataflow_readonly;
    GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO dataflow_readonly;
    ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO dataflow_readonly;
    ALTER DEFAULT PRIVILEGES IN SCHEMA monitoring GRANT SELECT ON TABLES TO dataflow_readonly;
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'Skipping dataflow_readonly role grants due to insufficient privileges.';
END $$;
