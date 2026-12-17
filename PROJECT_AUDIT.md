# DATAFLOW — Comprehensive Codebase & Architecture Audit

**Project:** `Automated-Weather-Data-Engineering-Platform` (DATAFLOW)  
**Audit Scope:** Full static code, SQL, dbt, Airflow, Docker, Streamlit, security, performance, and test suite inspection  
**Audit Policy:** Read-only assessment; zero source, schema, configuration, or test files modified.

---

## 1. Executive Summary

DATAFLOW is a working, well-structured end-to-end Medallion (`Bronze -> Silver -> Gold`) Weather Data Engineering platform tracking **238 Indian cities across all 28 States and 8 Union Territories** using Open-Meteo APIs, Python ETL, PostgreSQL, dbt Core, Apache Airflow, Docker Compose, and a bright-themed motion-driven Streamlit/Plotly dashboard.

The project already exceeds typical prototype quality in several areas: clean separation between `airflow` and `dbt` dependency trees (`/opt/dbt_venv`), parameterized SQL queries (`text()` bindings), atomic Bronze JSON writes, PostgreSQL `ON CONFLICT` upserts, schema/singular dbt tests, and a 42-test Pytest suite (`tests/`).

However, transitioning DATAFLOW from a strong local/portfolio platform to a **production-ready, multi-environment data platform** exposes **Critical** and **High** gaps around container security (`root` user in `Dockerfile`, `0.0.0.0` host port bindings, optional Airflow Fernet key), exception masking in Airflow task failure logging, cross-run isolation between Airflow tasks, full-table scans/materializations that degrade as historical archive volume scales, unpruned local file/log growth, dashboard date-filter inconsistency on city comparisons, and the absence of CI/CD, alerting, and schema versioning (Alembic).

---

## 2. Existing Architecture

DATAFLOW implements a five-stage containerized data pipeline:

1. **Source (`Open-Meteo API`)**: Centralized configuration (`OpenMeteoConfig`) querying `/v1/forecast` (default 7 forecast days) and `/v1/archive` across 238 canonical Indian locations in `ingestion/cities_catalog.json`.
2. **Bronze Layer (Raw Ingestion)**:
   - Writes atomic JSON envelopes (`data/bronze/<endpoint_type>/<city_slug>/<timestamp>_<hash12>.json`) via `.tmp` rename (`ingestion/raw_storage.py`).
   - Persists immutable JSONB payloads with SHA-256 `payload_hash` deduplication (`UNIQUE (city_name, endpoint_type, payload_hash)`) into `bronze.raw_weather_data`.
3. **Silver Layer (Validation, Cleaning & Staging)**:
   - Validates structural completeness and bounds (`transformation/validation.py`) and logs results to `monitoring.data_quality_results`.
   - Flattens hourly arrays, normalizes city aliases (e.g., `Bangalore` -> `Bengaluru`), converts timestamps to UTC, clips out-of-range measurements, interpolates short gaps, and deduplicates on `(city_name, observed_at, data_type)` (`transformation/clean.py`).
   - Saves Parquet snapshots (`data/silver/`) and performs batched idempotent upserts into `silver.stg_weather` via `psycopg2.extras.execute_values` (`transformation/transform.py`).
4. **Gold Layer (Warehouse & dbt Core)**:
   - Python ETL populates `gold.dim_city`, upserts `gold.fact_weather`, and aggregates `gold.daily_weather_summary`.
   - dbt Core (`dbt_project/`) builds staging views (`dbt_staging.stg_cities`, `dbt_staging.stg_weather_observations`), an intermediate enriched view (`dbt_intermediate.int_weather_enriched`), and analytical tables (`gold.mart_daily_city_weather`, `gold.mart_monthly_city_weather`, `gold.mart_city_weather_trends`).
5. **Orchestration & Presentation**:
   - **Apache Airflow** (`weather_data_pipeline`, `@daily`, `LocalExecutor`) orchestrates 7 sequential `PythonOperator` tasks via `transformation/pipeline_tasks.py`.
   - **Streamlit + Plotly** (`dashboard/app.py`) renders Overview KPIs, interactive Weather Analytics (temperature, humidity, rainfall, wind, Play/Pause time-lapse, India map), and Data Engineering Monitoring (animated SVG Bronze->Silver->Gold lineage, task run outcomes, and DQ audit logs).

```text
Open-Meteo API ──▶ Python Extract ──▶ Bronze (JSON + bronze.raw_weather_data)
                                                │
                                                ▼ (Validate Raw -> Clean -> Validate Silver)
                                      Silver (Parquet + silver.stg_weather)
                                                │
                      ┌─────────────────────────┴──────────────────────────┐
                      ▼                                                    ▼
        Python ETL (gold.fact_weather,                       dbt Core (/opt/dbt_venv)
          gold.daily_weather_summary)             (stg_* -> int_weather_enriched -> gold.mart_*)
                      └─────────────────────────┬──────────────────────────┘
                                                ▼
                         PostgreSQL Monitoring + Streamlit/Plotly UI (:8501)
```

---

## 3. Current Folder Structure

Verified repository layout at `Automated-Weather-Data-Engineering-Platform/`:

```text
Automated-Weather-Data-Engineering-Platform/
├── .dockerignore
├── .env.example
├── .gitignore
├── .streamlit/
│   └── config.toml                          # Bright light theme & disabled telemetry
├── Dockerfile                               # Multi-target: 'app' (Streamlit) & 'airflow' (Airflow 2.10.5 + /opt/dbt_venv)
├── docker-compose.yml                       # 5 services: postgres, airflow-init, airflow-webserver, airflow-scheduler, streamlit
├── requirements.txt                         # Core ETL, dbt, Streamlit, Plotly, Pytest dependencies
├── README.md                                # Architecture & setup guide
├── airflow/
│   └── dags/
│       └── weather_data_pipeline.py         # 7-task @daily Airflow DAG
├── ingestion/
│   ├── cities_catalog.json                  # 238 Indian cities across 28 States & 8 UTs
│   ├── api_client.py                        # OpenMeteoClient, batch chunking, manual retry/backoff
│   ├── raw_storage.py                       # Bronze JSON + PostgreSQL raw storage persistence
│   └── extract.py                           # Extraction orchestrator, logging & CLI entrypoint
├── transformation/
│   ├── clean.py                             # Normalization, UTC parsing, range cleaning, deduplication
│   ├── validation.py                        # Bronze/Silver DQ checks & monitoring persistence
│   ├── transform.py                         # Parquet I/O, execute_values upserts, fact & summary loads
│   └── pipeline_tasks.py                    # Shared Airflow task callables & dbt CLI runner
├── database/
│   ├── connection.py                        # DatabaseConfig, thread-safe SQLAlchemy Engine singleton, catalog sync
│   ├── schema.sql                           # Schemas (bronze, silver, gold, monitoring), DDL, constraints, indexes, seed
│   └── init_databases.sh                    # Postgres entrypoint script creating 'airflow' DB + initializing warehouse
├── dbt_project/
│   ├── dbt_project.yml                      # Model materialization & custom schema config
│   ├── profiles.yml                         # 'dev' and 'docker' PostgreSQL targets from env vars
│   ├── macros/
│   │   └── generate_schema_name.sql         # Direct custom schema routing without target prefix
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml                  # silver.stg_weather, gold.dim_city, gold.fact_weather declarations
│   │   │   ├── stg_cities.sql
│   │   │   ├── stg_weather_observations.sql
│   │   │   └── schema.yml                   # Staging tests (unique, not_null, relationships, accepted_values)
│   │   ├── intermediate/
│   │   │   ├── int_weather_enriched.sql     # WMO labels, rain flags, comfort bands, 24h rolling avg
│   │   │   └── schema.yml
│   │   └── marts/
│   │       ├── mart_daily_city_weather.sql
│   │       ├── mart_monthly_city_weather.sql
│   │       ├── mart_city_weather_trends.sql
│   │       └── schema.yml
│   └── tests/
│       └── assert_daily_min_le_max_temp.sql # Singular dbt test
├── dashboard/
│   ├── app.py                               # Main Streamlit application & sidebar filters
│   ├── queries.py                           # Parameterized SQL queries & dbt-mart fallback logic
│   ├── styles.py                            # Bright frosted-glass CSS & keyframes
│   └── components/
│       └── motion_widgets.py                # Hero header, JS count-up KPI cards, SVG lineage, Plotly wrappers
├── data/
│   ├── bronze/                              # Runtime Bronze JSON storage (gitignored contents)
│   └── silver/                              # Runtime Silver Parquet storage (gitignored contents)
├── logs/                                    # Runtime ETL logs & JSON pipeline reports (gitignored contents)
└── tests/
    ├── conftest.py
    ├── test_airflow_dag.py                  # DAG structure unit test + 7-task E2E test
    ├── test_dashboard.py                    # Compile, motion wrapper, query unit & live DB tests
    ├── test_database.py                     # Config, schema DDL, constraints & TX rollback tests
    ├── test_dbt.py                          # dbt parse & live dbt run/test integration
    ├── test_ingestion.py                    # Retry, batching, idempotency & live Open-Meteo test
    └── test_transformation.py               # Cleaning, validation, Parquet roundtrip & upsert idempotency tests
```

---

## 4. Technologies Currently Implemented

| Category | Technology / Version Bounds | Usage in Project |
| :--- | :--- | :--- |
| Language & Runtime | Python 3.11 (Docker) / 3.11–3.13 (local) | Core ETL, DAG handlers, tests, dashboard |
| API Ingestion | `requests` (`>=2.32.3,<3.0.0`) | Open-Meteo `/v1/forecast` & `/v1/archive` HTTP calls |
| Data Processing | `pandas` (`>=2.2.3,<3.2.0`), `numpy` (`>=2.0.0,<2.6.0`), `pyarrow` (via Streamlit) | Array flattening, interpolation, deduplication, Parquet I/O |
| Validation & Config | `pydantic` (`>=2.9.0,<3.0.0`), `python-dotenv` (`>=1.0.1,<2.0.0`) | Env loading; *note: custom validators used over Pydantic models* |
| Database & ORM | PostgreSQL 16 (`postgres:16-alpine`), `SQLAlchemy` (`>=2.0.35,<2.2.0`), `psycopg2-binary` | Warehouse schemas, pooling, `execute_values` upserts |
| Transformation | `dbt-core` (`>=1.10.0,<1.12.0`), `dbt-postgres` | Staging/intermediate views, Gold marts, SQL tests |
| Orchestration | `apache/airflow:2.10.5-python3.11` (`LocalExecutor`) | Scheduled/manual 7-task DAG `weather_data_pipeline` |
| Visualization | `streamlit` (`>=1.45.0,<2.0.0`), `plotly` (`>=5.24.0,<7.3.0`) | Interactive multi-section UI, maps, time-lapse charts |
| Testing | `pytest` (`>=8.3.0,<10.0.0`), `pytest-mock` | Unit, validation, dbt, and live Postgres integration tests |
| Containers | Docker multi-stage/target `Dockerfile`, Docker Compose | Local multi-container stack |
| Declared Unused | `tenacity` (`>=8.5.0,<10.0.0`) in `requirements.txt` | Installed in containers, not imported in codebase |

---

## 5. Audit Findings by Layer

### 5.1 API Integration (`ingestion/api_client.py`, `ingestion/extract.py`)
- **Completed:** Centralized `OpenMeteoConfig`, validation of `start_date <= end_date`, batch requests (50 cities/chunk) with automatic fallback to single-city requests, retry handling on HTTP `429`/`5xx` and network errors, strict 4xx non-retry fail-fast.
- **Issues Found:**
  1. **Positional Batch Zipping Without Coordinate Verification (`ingestion/api_client.py`):** `fetch_forecasts_batch` / `fetch_historical_batch` iterate `zip(chunk, payloads)` assuming Open-Meteo always returns payloads in the exact input coordinate order without cross-checking returned `latitude`/`longitude` or list length equality beyond `_parse_batch_response`.
  2. **Incorrect Endpoint Label in Batch Logs (`ingestion/api_client.py`):** `_execute_batch_request` logs `"Requesting Open-Meteo forecast %s"` even when `endpoint_type == "archive"`.
  3. **Partial Batch + Full City Fallback Waste (`ingestion/extract.py`):** If batch extraction fails partway through chunks (after persisting earlier chunks) and enters the single-city fallback, fallback iterates over *all* `target_cities` rather than only unpersisted cities, doubling API calls.
  4. **Un-mocked Edge Case:** Retry logic is implemented manually via `while attempt <= max_retries` + `time.sleep` rather than using `tenacity` (which remains unused in `requirements.txt`), and there is no test covering partial/mismatched `fetch_historical_batch` failures.

### 5.2 Database Configuration & Schema (`database/connection.py`, `database/schema.sql`, `database/init_databases.sh`)
- **Completed:** Clean Medallion schemas (`bronze`, `silver`, `gold`, `monitoring`), appropriate constraints (`CHECK`, `UNIQUE`, `FK`s), JSONB storage with SHA-256 `payload_hash`, `ON CONFLICT` upserts, connection pooling (`pool_pre_ping=True`), masked URL logging.
- **Issues Found:**
  1. **No Formal Schema Migration Tool (Alembic):** `database/schema.sql` combines DDL (`CREATE TABLE IF NOT EXISTS`) with inline one-off DML migrations (`UPDATE`/`DELETE` converting `'Bangalore'` -> `'Bengaluru'`). Executing `initialize_schema()` runs the full script and 238-row catalog sync repeatedly.
  2. **Missing Covering Index for Latest Bronze Snapshot Lookup:** `fetch_bronze_records(run_id=None)` runs `SELECT DISTINCT ON (city_name, endpoint_type) ... ORDER BY city_name, endpoint_type, extracted_at DESC, id DESC`, whereas `idx_raw_weather_city_endpoint` only indexes `(city_name, endpoint_type, extracted_at DESC)` (missing `id DESC` tie-breaker).
  3. **No PostgreSQL `statement_timeout`:** Long-running dashboard analytics or dbt rebuilds have no query execution cap at the engine/session level.
  4. **Expensive Exact Table Counts (`database/connection.py`):** `fetch_table_counts()` issues 7 sequential `SELECT COUNT(*)` queries, which becomes slower as `silver.stg_weather` and `gold.fact_weather` accumulate millions of rows.

### 5.3 Python ETL Engine (`ingestion/raw_storage.py`, `transformation/clean.py`, `transformation/validation.py`, `transformation/transform.py`)
- **Completed:** Idempotent Bronze file/DB storage, deterministic `SILVER_COLUMNS`, range sanitization, type casting, UTC normalization, vectorized/batched `execute_values` PostgreSQL upserts (`page_size=2000`), structured validation reports persisted to PostgreSQL.
- **Issues Found:**
  1. **Per-City DB Transaction Overhead (`ingestion/raw_storage.py`):** `save_bronze_db` opens a new connection and commits once *per city* (~238 roundtrips per forecast run) instead of batching inserts/lookups within a single transaction.
  2. **Row-Wise `.apply()` Bottleneck (`transformation/clean.py`):** `_normalize_city_metadata` runs `cleaned.apply(_map_city, axis=1, result_type="expand")` over all flattened rows (~40k rows per forecast run; millions during archive backfills) instead of vectorized `.str.lower().map(...)` lookups.
  3. **Positional Time-Gap Blind Interpolation (`transformation/clean.py`):** `interpolate(method="linear", limit=2, limit_area="inside")` interpolates across adjacent DataFrame rows without verifying a 1-hour timestamp interval (`observed_at.diff() == 1h`), which can interpolate across multi-day outages.
  4. **Full-Table Gold Aggregation Scan (`transformation/transform.py`):** `refresh_daily_weather_summary()` aggregates the *entire* `gold.fact_weather` table on every run instead of recalculating only touched `(city_id, observation_date)` partitions.
  5. **Dual Daily Summary Logic:** `gold.daily_weather_summary` (Python SQL, lacks `data_type` dimension) duplicates aggregation responsibilities handled by dbt's `gold.mart_daily_city_weather`.
  6. **Unbounded Local Disk Accumulation:** Historical JSONs (`data/bronze/`), Parquet files (`data/silver/weather_silver_*.parquet`), logs (`logs/dataflow.log` using non-rotating `logging.FileHandler`), and pipeline JSON reports (`logs/pipeline_report_*.json`) are never rotated, compressed, or pruned.

### 5.4 Apache Airflow DAG & Task Handlers (`airflow/dags/weather_data_pipeline.py`, `transformation/pipeline_tasks.py`)
- **Completed:** Correct 7-task linear dependency graph (`extract_weather_data >> validate_raw_data >> transform_weather_data >> load_to_postgres >> run_dbt_models >> run_data_quality_checks >> generate_pipeline_report`), `@daily` schedule, `catchup=False`, `max_active_runs=1`, `retries=3` with exponential backoff, manual `dag_run.conf` overrides.
- **Issues Found:**
  1. **Exception Masking on Failure (`transformation/pipeline_tasks.py`):** All 7 task handlers call `_log_task_event(..., status="FAILED")` inside `except Exception:` without an inner `try/except`. If PostgreSQL is down or refusing connections, `_log_task_event` raises `OperationalError` and overwrites the true root cause exception. (`ingestion/extract.py` has the same fragility on `_log_execution_start` / `_log_execution_finish`.)
  2. **Weak Inter-Task Data Scoping (`transformation/pipeline_tasks.py`):** `task_validate_raw_data` and `task_transform_weather_data` pass `source_run_id=None`, reading the latest global snapshot per `(city_name, endpoint_type)` instead of scoped `raw_ids` or `run_id` passed from upstream XCom.
  3. **Missing `timeout` & Live Output in dbt Subprocess (`transformation/pipeline_tasks.py`):** `_run_dbt_cli` runs `subprocess.run(..., check=False)` with no `timeout=` and suppresses dbt stdout/stderr unless `returncode != 0`.
  4. **Incomplete Execution Report (`transformation/pipeline_tasks.py`):** `task_generate_pipeline_report` queries `monitoring.pipeline_execution_logs` *before* logging its own `SUCCESS` entry, so its own task record never appears inside `tasks_logged` in the exported report file.
  5. **DAG Operational Gaps:** No task-level `execution_timeout`, no SLA monitoring, no external alerting (`on_failure_callback` only writes to local Python logger), no separate historical archive backfill DAG (scheduled `@daily` runs only hit forecast), and `initialize_schema()` runs unnecessarily on every extraction task.

### 5.5 dbt Models & Tests (`dbt_project/`)
- **Completed:** Clean staging/intermediate/mart separation, custom `generate_schema_name` macro, `sources.yml` definitions, schema tests (`unique`, `not_null`, `relationships`, `accepted_values`), and singular test `assert_daily_min_le_max_temp.sql`.
- **Issues Found:**
  1. **Full Table Rebuilds & Lock/Drop Contention (`dbt_project/dbt_project.yml`):** `marts` use `materialized: table`, causing full scans and `DROP/CREATE` swaps on every run. Under concurrent dashboard queries, `DROP` transitions or missing post-build indexes degrade UX.
  2. **No dbt Source Freshness Checks (`models/staging/sources.yml`):** `loaded_at_field` and `freshness` blocks are absent.
  3. **Referential Fragility on Deactivated Cities (`stg_cities.sql` & `models/staging/schema.yml`):** `stg_cities` filters `WHERE is_active = TRUE`, whereas `stg_weather_observations` enforces `relationships` against `stg_cities` across all historical rows. Deactivating any city breaks dbt tests.
  4. **Unweighted Monthly Mean (`mart_monthly_city_weather.sql`):** Computes `AVG(avg_temperature_c)` from daily rows rather than weighting by `observation_count` (minor bias when partial boundary days exist).

### 5.6 Docker & Infrastructure (`Dockerfile`, `docker-compose.yml`, `.env.example`, `database/init_databases.sh`)
- **Completed:** PostgreSQL `16-alpine` health check, dedicated `airflow` metadata DB + `dataflow_dw` warehouse separation, Airflow DB auto-migration via `airflow-init`, isolated `/opt/dbt_venv` preventing `SQLAlchemy < 2.0` conflict with `SQLAlchemy >= 2.0`, persistent `postgres_data` named volume.
- **Issues Found:**
  1. **`app` Container Runs as `root` (`Dockerfile`):** Streamlit runs as UID `0` without `USER` drop.
  2. **Bloated `app` Image (`Dockerfile`):** Installs `build-essential` and all of `requirements.txt` (including `dbt-core`, `dbt-postgres`, `pytest`) into the frontend dashboard container.
  3. **Public Host Port Exposure (`docker-compose.yml`):** Binds `5432:5432`, `8080:8080`, and `8501:8501` to all interfaces (`0.0.0.0`) instead of `127.0.0.1` for local deployments.
  4. **Weak / Optional Airflow Cryptography (`.env.example`):** `AIRFLOW__CORE__FERNET_KEY` is commented out, and `AIRFLOW__WEBSERVER__SECRET_KEY` defaults to a static string (`change_me_airflow_webserver_secret_key`).
  5. **Swallowed Init Errors (`docker-compose.yml`):** `airflow-init` appends `|| true` to `airflow users create`, hiding genuine database or configuration errors during user provisioning.
  6. **Missing Resource Controls & `Dockerfile` Healthcheck:** No `mem_limit` / `cpus` bounds on containers (Airflow + Postgres + Streamlit can exhaust Docker Desktop RAM on large archive runs), no `HEALTHCHECK` inside `Dockerfile`, and `LocalExecutor` limits Airflow to a single container.

### 5.7 Streamlit Dashboard (`dashboard/app.py`, `dashboard/queries.py`, `dashboard/styles.py`, `dashboard/components/motion_widgets.py`)
- **Completed:** Crisp light/frosted-glass design matching `.streamlit/config.toml`, parameterized SQLAlchemy queries, dbt-mart fallback, empty-selection safety, 60s `@st.cache_data`, accessible `@media (prefers-reduced-motion: reduce)` handling, interactive Play/Pause time-lapse scatter, India map, animated SVG lineage, and monitoring audit views.
- **Issues Found:**
  1. **Date Range Filter Ignored by City Comparison & Map (`dashboard/app.py` & `dashboard/queries.py`):** `fetch_city_comparison` accepts no `start_date`/`end_date` arguments, so Wind Speed Comparison, India Weather Map, City Comparison scatter, and the summary table reflect all-time records even when the user restricts `Observation Date Range`.
  2. **Responsive Iframe Clipping (`dashboard/components/motion_widgets.py`):** `render_animated_kpi_cards` sets `overflow: hidden` with a fixed `components.html(..., height=162)` even though `.kpi-grid` wraps from 5 columns into 2 columns below `960px` width—clipping the bottom rows on tablets/narrow windows. `render_data_lineage_flow` similarly uses fixed `height=232` while wrapping nodes below `900px`.
  3. **Unbounded Hourly Query Payload (`dashboard/queries.py`):** Selecting all 238 cities across multi-week/month archive data fetches every row from `gold.fact_weather` without limit or server-side aggregation, straining memory and Plotly rendering.
  4. **Misleading Radio Option Label (`dashboard/app.py`):** `"Daily Avg & 7d Moving Avg (°C)"` only plots `avg_temperature_c` as lines (`temp_7d_moving_avg_c` is hover-only rather than a second trace).
  5. **Fallback Filter Drop (`dashboard/queries.py`):** In `fetch_daily_weather_trends`, fallback queries against `gold.daily_weather_summary` ignore `data_type` because the fallback table lacks that column.
  6. **Dead CSS Keyframe (`dashboard/styles.py`):** Defines `@keyframes sheenSweep` while cards actually transition `.sheen { left: ... }`.

### 5.8 Testing & DevOps Quality (`tests/`, `README.md`)
- **Completed:** 6 test files (plus `conftest.py`) covering config parsing, mocks, schema constraints, Parquet roundtrips, dbt parse/run/test, DAG structure, and end-to-end 7-task live flow (42 collected tests total).
- **Missing:**
  1. **No CI/CD Automation (`.github/workflows/`):** No automated test, lint (`ruff`/`black`/`mypy`), `dbt parse`, or Docker build verification on push/PR.
  2. **Stale Links in `README.md`:** Links on lines 25, 161, and 163 still point to `file:///c:/Users/susha/OneDrive/Desktop/DataFlow/...` after the repository rename.
  3. **Test Gaps:** No tests for `fetch_historical_batch` failure scenarios, Airflow task DB-down exception preservation, `fetch_city_comparison` date filtering (currently absent), dashboard `components.html` layout edge cases, or concurrency/lock behavior.

---

## 6. Consolidated Bug & Risk Register (Prioritized)

| Severity | Component | Finding | Exact Location |
| :--- | :--- | :--- | :--- |
| **Critical** | Security / Docker | `app` (Streamlit) container runs as `root` user | `Dockerfile` (`app` stage) |
| **Critical** | Security / Env | `AIRFLOW__CORE__FERNET_KEY` commented out; static placeholder webserver secret key in `.env.example` | `.env.example` |
| **Critical** | Security / Network | Postgres (`5432`), Airflow (`8080`), Streamlit (`8501`) bind to `0.0.0.0` instead of `127.0.0.1` | `docker-compose.yml` |
| **Critical** | Reliability / Airflow | `_log_task_event(..., status="FAILED")` in `except Exception` unguarded; DB outage masks root exception | `transformation/pipeline_tasks.py`, `ingestion/extract.py` |
| **High** | Data Correctness / Airflow | `validate_raw_data` & `transform_weather_data` ignore upstream `run_id` (`source_run_id=None`), creating cross-run race risk | `transformation/pipeline_tasks.py` |
| **High** | Dashboard / Correctness | `fetch_city_comparison` ignores `start_date`/`end_date` sidebar filter; map/wind/table disagree with trend charts | `dashboard/queries.py`, `dashboard/app.py` |
| **High** | Performance / DB | `save_bronze_db` commits 1 SQLAlchemy connection per city (238 commits/run) instead of batching | `ingestion/raw_storage.py` |
| **High** | Performance / dbt | Marts use full `table` materializations (`DROP`/`CREATE`) with no incremental strategy or Gold mart indexes | `dbt_project/dbt_project.yml`, `models/marts/*.sql` |
| **High** | Performance / ETL | `refresh_daily_weather_summary` re-aggregates entire `gold.fact_weather` table on every run | `transformation/transform.py` |
| **High** | UI / Responsiveness | Fixed iframe height (`162px`) + `overflow: hidden` clips KPI cards when `.kpi-grid` wraps below `960px` | `dashboard/components/motion_widgets.py` |
| **High** | Ops / Disk Exhaustion | No log rotation (`FileHandler`) and no retention pruning for `data/bronze/`, `data/silver/`, `logs/`, `airflow/logs/` | `ingestion/extract.py`, `transformation/transform.py`, `docker-compose.yml` |
| **Medium** | ETL Correctness | `_handle_out_of_range_and_missing` linearly interpolates across non-contiguous time gaps (`diff != 1h`) | `transformation/clean.py` |
| **Medium** | Performance / ETL | `_normalize_city_metadata` uses row-wise `.apply()` instead of vectorized mapping | `transformation/clean.py` |
| **Medium** | Performance / UI | `fetch_hourly_weather` has no row cap/downsampling when all 238 cities + long archive ranges are selected | `dashboard/queries.py` |
| **Medium** | Observability | `_run_dbt_cli` lacks `timeout=` and suppresses stdout on success; `generate_pipeline_report` excludes itself from report | `transformation/pipeline_tasks.py` |
| **Medium** | API Correctness | Batch endpoint zips responses positionally without coordinate check; logs `"forecast"` even for `"archive"` calls | `ingestion/api_client.py` |
| **Medium** | Migrations / Ops | `schema.sql` mixes DDL + legacy `UPDATE`/`DELETE` DML and runs on every DAG execution | `database/schema.sql`, `transformation/pipeline_tasks.py` |
| **Medium** | dbt Data Model | `stg_cities` (`is_active = TRUE`) breaks `stg_weather_observations` relationship test if a city is ever deactivated | `dbt_project/models/staging/stg_cities.sql` |
| **Medium** | Infrastructure | `app` image includes `build-essential`, `dbt`, `pytest`; no container resource limits; `airflow-init` uses `\|\| true` | `Dockerfile`, `docker-compose.yml` |
| **Low** | Dashboard / UX | `"Daily Avg & 7d Moving Avg (°C)"` option does not plot the 7d moving avg trace; fallback drops `data_type`; unused `sheenSweep` | `dashboard/app.py`, `dashboard/queries.py`, `dashboard/styles.py` |
| **Low** | Maintenance | Unused dependency `tenacity` in `requirements.txt`; stale `DataFlow` file links in `README.md` | `requirements.txt`, `README.md` |
| **Low** | DevOps | No GitHub Actions CI pipeline for lint/unit tests/dbt parse/Docker build; no Slack/Email SLA alerts | Repo root (missing `.github/workflows/`) |

---

## 7. Proposed Production-Ready Architecture & Upgrade Plan

### Target Production Architecture
1. **Hardened Container & Secret Topology:**
   - Dedicated non-root runtime user in `Dockerfile` (`app`), slim split dependency files (`requirements-etl.txt`, `requirements-dashboard.txt`) so Streamlit carries zero build tools or dbt/pytest binaries, plus built-in `HEALTHCHECK`s.
   - Localhost port bindings (`127.0.0.1:...`) in `docker-compose.yml` (reverse proxy/TLS handles external ingress in cloud), mandatory `AIRFLOW__CORE__FERNET_KEY` validation, and memory/CPU resource caps.
2. **Versioned Schema & High-Throughput ETL:**
   - Adopt **Alembic** for explicit database migrations (`initialize_schema()` reserved for bootstrap/CLI, not repeated inside Airflow DAG tasks).
   - Batch `save_bronze_db` into single-transaction upserts (`INSERT ... ON CONFLICT DO NOTHING RETURNING`), add composite index `(city_name, endpoint_type, extracted_at DESC, id DESC)`, vectorize `_normalize_city_metadata`, enforce timestamp-aware gap interpolation (`diff == 1h`), and scope Airflow tasks strictly by `run_id` / XCom `raw_ids`.
   - Convert dbt marts (`mart_daily_city_weather`, `mart_monthly_city_weather`, `mart_city_weather_trends`) to **incremental models** with post-hook indexes and `sources.yml` freshness SLAs; either deprecate `gold.daily_weather_summary` in favor of dbt marts or make `refresh_daily_weather_summary` date-partitioned.
3. **Resilient Orchestration & Observability:**
   - Safe `_log_task_event` wrapper in failure handlers so DB errors never mask upstream exceptions.
   - Add subprocess `timeout`, `execution_timeout`, SLA misses, structured JSON logs with `RotatingFileHandler`, retention/cleanup DAG task or lifecycle policy for local Bronze/Silver/Report artifacts, and configurable webhook/Slack failure notifications.
   - Add a separate parameterized **`weather_archive_backfill`** DAG alongside the daily forecast DAG.
4. **Accurate, Scalable Analytics UI:**
   - Pass `start_date` and `end_date` into `fetch_city_comparison`; add 7-day rolling overlay line when `"Daily Avg & 7d Moving Avg (°C)"` is selected; auto-downsample or guard large `fetch_hourly_weather` queries; replace `COUNT(*)` sidebar queries with cached/estimated stats; make KPI/Lineage HTML components dynamically resize (`postMessage` or native responsive CSS cards) so mobile/tablet viewports never clip.
5. **CI/CD & Quality Gates:**
   - GitHub Actions workflow running `ruff`, `pytest -m "not integration"`, `dbt parse`, and `docker build` on every pull request.

---

## 8. Prioritized Execution Roadmap (Awaiting Approval)

### Phase A — Critical Security & Reliability Fixes (`Critical`)
1. Add non-root user, slim `dashboard`-only dependency install, and `HEALTHCHECK` to `Dockerfile`.
2. Bind Compose host ports to `127.0.0.1`, remove `|| true` in `airflow-init`, add container resource limits, and enforce `AIRFLOW__CORE__FERNET_KEY` generation/documentation.
3. Guard `_log_task_event` inside exception blocks (`transformation/pipeline_tasks.py`, `ingestion/extract.py`) so root failures are never masked.

### Phase B — Correctness, Run Isolation & Dashboard Consistency (`High`)
4. Scope `task_validate_raw_data` & `task_transform_weather_data` explicitly by upstream `run_id` / `raw_ids`, fix `task_generate_pipeline_report` self-logging order, and add dbt `subprocess.run(..., timeout=...)`.
5. Pass `start_date` / `end_date` into `fetch_city_comparison` and update `dashboard/app.py` so all charts honor the sidebar date picker.
6. Fix responsive KPI/Lineage height clipping in `dashboard/components/motion_widgets.py` and render the 7-day moving average trace cleanly.
7. Batch `save_bronze_db` into a single transaction + add matching Bronze index; remove `initialize_schema()` from per-run task execution.

### Phase C — Performance, Scalability & dbt Hardening (`High` / `Medium`)
8. Convert dbt Gold marts (`mart_daily_city_weather`, `mart_monthly_city_weather`, `mart_city_weather_trends`) to `incremental` with indexes, add dbt `freshness` checks, and resolve `stg_cities` deactivation integrity (`is_active` column instead of filtering out historical cities before joins/relationship checks).
9. Make `refresh_daily_weather_summary` incremental by affected dates (or unify on dbt marts), vectorize `_normalize_city_metadata`, and enforce 1h delta checks before linear interpolation.
10. Verify Open-Meteo batch response coordinates/order and fix archive batch logging label.
11. Add log rotation (`RotatingFileHandler`), artifact retention cleanup, PostgreSQL `statement_timeout`, and row-limit/downsampling safeguards in `dashboard/queries.py`.

### Phase D — Migrations, CI/CD & Documentation Hygiene (`Medium` / `Low`)
12. Introduce Alembic migrations (separating schema migrations from `schema.sql` bootstrap).
13. Add GitHub Actions CI (`.github/workflows/ci.yml`), failure alert hooks, and a dedicated archive backfill DAG.
14. Clean up `requirements.txt` (remove or adopt `tenacity`), update `README.md` file links, remove dead CSS in `styles.py`, and expand Pytest coverage for all new behaviors.

---

**Audit Status:** Complete. **Awaiting user approval before implementing any changes.**
