# DATAFLOW — PostgreSQL Relational & Warehouse Schema Documentation

DATAFLOW combines a **3NF Normalized Relational Architecture** (managed via SQLAlchemy 2.0 ORM and Alembic versioned migrations in `public.*`) with the existing **Medallion Warehouse Layers** (`bronze`, `silver`, `gold`, `monitoring`), preserving all historical warehouse tables and existing rows during upgrades.

---

## 1. Entity-Relationship Diagram (Normalized Schema)

```mermaid
erDiagram
    locations ||--o{ weather_raw : "receives API payloads"
    locations ||--o{ weather_observations : "records hourly weather"
    locations ||--o{ ingestion_logs : "tracks extraction telemetry"
    pipeline_runs ||--o{ weather_raw : "executes extraction"
    pipeline_runs ||--o{ weather_observations : "loads batch"
    pipeline_runs ||--o{ ingestion_logs : "records logs"
    weather_raw ||--o{ weather_observations : "parsed into hourly rows"

    locations {
        int location_id PK
        varchar city_name UK
        varchar city_slug UK
        varchar state
        varchar country
        float latitude
        float longitude
        varchar timezone
        boolean is_capital
        boolean is_active
    }
    pipeline_runs {
        bigint run_pk PK
        varchar run_id UK
        varchar dag_id
        varchar trigger_source
        varchar status
        timestamptz started_at
        timestamptz finished_at
        float duration_seconds
    }
    weather_raw {
        bigint raw_id PK
        int location_id FK
        bigint pipeline_run_pk FK
        varchar run_id
        varchar endpoint_type
        jsonb payload
        varchar payload_hash
        text s3_uri
        timestamptz extracted_at
    }
    weather_observations {
        bigint observation_id PK
        int location_id FK
        bigint raw_id FK
        bigint pipeline_run_pk FK
        varchar run_id
        timestamptz observed_at
        date observation_date
        varchar data_type
        float temperature_c
        float relative_humidity_pct
        float precipitation_mm
        float rain_mm
        float wind_speed_kmh
        float wind_direction_deg
        float surface_pressure_hpa
        float pressure_msl_hpa
        int weather_code
        varchar weather_condition
    }
    ingestion_logs {
        bigint ingestion_log_id PK
        bigint pipeline_run_pk FK
        int location_id FK
        varchar run_id
        varchar endpoint_type
        varchar status
        int attempt_count
        int http_status
        int records_extracted
        int records_loaded
        float duration_ms
        text s3_uri
        timestamptz logged_at
    }
```

---

## 2. Normalized Tables (`database/models.py`)

| Table | Primary Key | Natural Unique Key(s) | Foreign Keys | Key Analytical / Lookup Indexes |
| :--- | :--- | :--- | :--- | :--- |
| `public.locations` | `location_id` | `uq_locations_city_name` (`city_name`), `uq_locations_city_slug` (`city_slug`) | — | `ix_locations_state_active` (`state`, `is_active`) |
| `public.pipeline_runs` | `run_pk` | `uq_pipeline_runs_run_id` (`run_id`) | — | `ix_pipeline_runs_status_started`, `ix_pipeline_runs_dag_started` |
| `public.weather_raw` | `raw_id` | `uq_weather_raw_loc_endpoint_hash` (`location_id`, `endpoint_type`, `payload_hash`) | `location_id` → `locations` (`RESTRICT`), `pipeline_run_pk` → `pipeline_runs` (`SET NULL`) | `ix_weather_raw_loc_endpoint_latest` (`location_id`, `endpoint_type`, `extracted_at`, `raw_id`), `ix_weather_raw_run_id` |
| `public.weather_observations` | `observation_id` | `uq_weather_obs_loc_time_type` (`location_id`, `observed_at`, `data_type`) | `location_id` → `locations` (`RESTRICT`), `raw_id` → `weather_raw` (`SET NULL`), `pipeline_run_pk` → `pipeline_runs` (`SET NULL`) | `ix_weather_obs_loc_date_type` (`location_id`, `observation_date`, `data_type`), `ix_weather_obs_observed_at`, `ix_weather_obs_run_id`, `ix_weather_obs_date_code` |
| `public.ingestion_logs` | `ingestion_log_id` | — | `pipeline_run_pk` → `pipeline_runs` (`SET NULL`), `location_id` → `locations` (`SET NULL`) | `ix_ingestion_logs_run_logged` (`run_id`, `logged_at`), `ix_ingestion_logs_loc_status` (`location_id`, `status`, `logged_at`) |

### Duplicate Handling & Idempotent UPSERT Guarantees
1. **Payload-Level Deduplication (`weather_raw`)**: `uq_weather_raw_loc_endpoint_hash` prevents storing duplicate JSON payloads during repeated API polling via `ON CONFLICT DO NOTHING RETURNING raw_id`.
2. **Observation-Level UPSERT (`weather_observations`)**: `WeatherWarehouseRepository.bulk_upsert_weather_observations()` pre-deduplicates incoming batches on `(location_id, observed_at, data_type)` and issues chunked PostgreSQL `INSERT ... ON CONFLICT DO UPDATE`, updating measurements cleanly when forecast corrections or archive updates arrive without creating duplicates.
3. **Preserved Medallion Layer (`database/schema.sql`)**: Existing schemas (`bronze`, `silver`, `gold`, `monitoring`) and all historical rows remain untouched, upgraded non-destructively with extra covering indexes (`idx_raw_weather_city_endpoint_latest`, `idx_stg_weather_city_type_observed`, `idx_fact_weather_type_date_city`) and synced via `WeatherWarehouseRepository.sync_from_medallion()`.

---

## 3. Connection Pooling & Transaction Management (`database/connection.py`)

Configured via environment variables (no hardcoded credentials):
- `POSTGRES_POOL_SIZE` (default `5`), `POSTGRES_MAX_OVERFLOW` (default `10`), `POSTGRES_POOL_RECYCLE` (default `1800s`), `POSTGRES_POOL_TIMEOUT` (default `30s`)
- `POSTGRES_CONNECT_TIMEOUT` (default `10s`) and `POSTGRES_STATEMENT_TIMEOUT_MS` (default `60000ms` via PostgreSQL `options='-c statement_timeout=...'`)
- Pre-ping enabled (`pool_pre_ping=True`) to recover gracefully from container/DB restarts
- Transactional boundaries managed automatically via `get_connection()` (`engine.begin()`) and `get_session()` (auto-commit on exit, automatic `rollback()` on exception).

---

## 4. Alembic Database Migrations (`alembic.ini`, `database/migrations/`)

| Revision | Purpose | Data Safety |
| :--- | :--- | :--- |
| `20261215_0001` | Baseline verification of Medallion schemas (`bronze`, `silver`, `gold`, `monitoring`) & 238-city catalog | Idempotent (`CREATE TABLE IF NOT EXISTS`); `downgrade()` preserves data |
| `20261215_0002` | Creates normalized relational tables (`locations`, `pipeline_runs`, `weather_raw`, `weather_observations`, `ingestion_logs`), covering indexes, and **non-destructively backfills existing records** | Uses `INSERT ... ON CONFLICT DO NOTHING`; zero rows deleted or overwritten |

### Migration Commands
```powershell
# Install updated dependencies (includes alembic)
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# Check current migration revision
.\.venv\Scripts\python.exe -m alembic current

# Apply all pending migrations cleanly (preserves existing data & backfills normalized tables)
.\.venv\Scripts\python.exe -m alembic upgrade head

# View migration history
.\.venv\Scripts\python.exe -m alembic history --verbose

# Generate SQL offline without executing (dry-run review)
.\.venv\Scripts\python.exe -m alembic upgrade head --sql
```

---

## 5. Medallion & Monitoring Schemas (`database/schema.sql`)

In addition to the normalized `public.*` 3NF layer, DATAFLOW preserves dedicated Medallion & observability schemas:

| Schema.Table | Purpose | Unique / Integrity Constraints |
| :--- | :--- | :--- |
| `bronze.raw_weather_data` | Immutable raw API JSON payloads & request metadata | `uq_raw_weather_payload_hash` (`city_name`, `endpoint_type`, `payload_hash`) |
| `silver.stg_weather` | Cleaned, UTC-standardized hourly staging records | `uq_stg_weather_city_time_type` (`city_name`, `observed_at`, `data_type`), bounds checks |
| `gold.dim_city` | Tracked Indian city dimension (238 cities across 28 States + 8 UTs) | `city_name UNIQUE`, coordinate range checks |
| `gold.fact_weather` | Conformed analytical hourly fact table | `uq_fact_weather_city_time_type` (`city_id`, `observed_at`, `data_type`), FK → `gold.dim_city` |
| `gold.daily_weather_summary` | Daily warehouse rollups (`avg`/`min`/`max` temp, humidity, precip, wind) | `uq_daily_summary_city_date` (`city_id`, `summary_date`), FK → `gold.dim_city` |
| `monitoring.pipeline_execution_logs` | Per-task run telemetry (`status`, row counts, `duration_seconds`, errors) | Valid status check + indexes on `(run_id, task_name)`, `(started_at)`, `(status)` |
| `monitoring.data_quality_results` | Automated Bronze/Silver/Gold/Freshness SLA audit trail | Layer & status checks (`PASS`, `WARN`, `FAIL`) |

### Least-Privilege Access Control & Transport TLS
- `database/schema.sql` idempotently provisions a read-only analytics role **`dataflow_readonly`** (`NOLOGIN`, `SELECT` on `gold` and `monitoring` schemas only, guarded for non-superuser managed DB compatibility).
- `DatabaseConfig` enforces valid `POSTGRES_SSLMODE` settings (`disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`) for encrypted connections in production.
