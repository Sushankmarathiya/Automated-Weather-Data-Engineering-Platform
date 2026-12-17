# DATAFLOW — Automated Weather Data Engineering Platform

> **GitHub Repository Description (for About section):**
> *Production-grade end-to-end weather data engineering platform built with Python, Open-Meteo API, AWS S3, PostgreSQL, Alembic, Apache Airflow, dbt Core, Docker, and Streamlit across 238 Indian cities.*

[![Python 3.11–3.13](https://img.shields.io/badge/Python-3.11%E2%80%933.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow 2.10.5](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)](AIRFLOW_DOCUMENTATION.md)
[![dbt Core 1.11](https://img.shields.io/badge/dbt%20Core-1.11-FF694B?logo=dbt&logoColor=white)](DBT_DOCUMENTATION.md)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](DATABASE_SCHEMA.md)
[![Streamlit](https://img.shields.io/badge/Streamlit-Analytics%20UI-FF4B4B?logo=streamlit&logoColor=white)](dashboard/app.py)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

---

## 1. Project Introduction

**DATAFLOW (DataFlow – Weather Intelligence Platform)** is an end-to-end, containerized data engineering platform that automates ingestion, raw data lake archiving, validation, cleaning, relational warehousing, SQL analytics modeling, workflow orchestration, data quality auditing, and interactive weather visualization for **238 Indian cities covering all 28 States and 8 Union Territories**.

Instead of relying on brittle one-off scripts or live API polling from dashboards, DATAFLOW implements a modern **Medallion Lakehouse Architecture (Bronze → Silver → Gold)** backed by PostgreSQL 16, AWS S3 (with LocalStack support), Apache Airflow, dbt Core, Alembic migrations, Pytest, and a bright minimalist Streamlit + Plotly UI.

---

## 2. Problem Statement

Real-world weather analytics teams face recurring operational bottlenecks when building weather pipelines:
- **Unreliable upstream API calls**: Repeating uncached API requests wastes quotas, fails on transient `429`/`5xx`/timeouts, and risks duplicate records across retries.
- **Lack of schema guarantees**: Untyped JSON blobs break downstream BI charts when timestamps lack timezone normalization or values fall outside physical bounds.
- **Coupled dashboards**: Querying external APIs on every page refresh creates slow, rate-limited dashboards instead of reproducible historical & forecast analytics.
- **Dependency & DB conflicts**: Co-locating Apache Airflow (`SQLAlchemy < 2.0`) alongside modern ETL/dbt stacks (`SQLAlchemy 2.x`, `dbt-core 1.11`) breaks monolithic virtual environments unless isolated cleanly.

DATAFLOW solves these challenges with idempotent content-hash ingestion, decoupled XCom staging, Alembic-versioned PostgreSQL schemas, dbt Gold marts, isolated Docker environments, and comprehensive monitoring.

---

## 3. Architecture Overview

```mermaid
flowchart LR
    API["Open-Meteo API\n(/v1/forecast & /v1/archive)\n238 Indian Cities"] -->|"Retries + Validation"| S3["AWS S3 Data Lake\nraw/ -> processed/ -> analytics/\n(or LocalStack / data/lake)"]
    API -->|"Content-Hash Dedup"| BRONZE["Bronze Layer\nbronze.raw_weather_data\npublic.weather_raw"]
    BRONZE -->|"Pandas Cleaning & DQ"| SILVER["Silver Layer\nsilver.stg_weather\nParquet Files"]
    SILVER -->|"Batch UPSERT"| GOLD["PostgreSQL Warehouse\ngold.dim_city, fact_weather\npublic.weather_observations"]
    GOLD -->|"dbt build (Isolated venv)"| DBT["Gold Analytical Marts\nmart_daily_temperature\nmart_monthly_weather_trends\nmart_location_comparison"]
    DBT -->|"Parameterized SQL"| UI["Streamlit + Plotly\n7-Section Intelligence UI"]
    AF["Apache Airflow 2.10.5\n9-Task DAG + Isolated Metadata DB"] -.->|"Orchestrates & Audits"| BRONZE
    AF -.->|"Monitors Freshness & DQ"| DBT
```

Detailed architectural breakdown: **[ARCHITECTURE.md](ARCHITECTURE.md)**

---

## 4. Technology Stack

| Layer | Technologies |
| :--- | :--- |
| **Data Source** | Open-Meteo REST API (`/v1/forecast`, `/v1/archive`) |
| **Ingestion & ETL** | Python 3.11–3.13, Pandas, NumPy, PyArrow, Requests, Tenacity, Pydantic |
| **Cloud Storage** | AWS S3 (`boto3`), LocalStack (`--profile aws-local`), Atomic Local Lake Fallback |
| **Data Warehouse & Migrations** | PostgreSQL 16, SQLAlchemy 2.1, Psycopg2, Alembic |
| **Orchestration** | Apache Airflow 2.10.5 (`LocalExecutor`, dedicated `airflow-metadata-db`) |
| **Analytical Modeling** | dbt Core 1.11 + `dbt-postgres` (isolated in `/opt/dbt_venv`) |
| **Analytics Dashboard** | Streamlit, Plotly, Custom Bright Frosted CSS & Animated SVG Lineage |
| **Testing & SRE Quality** | Pytest, `pytest-mock`, Ruff rules (`pyproject.toml`), Secret Redaction & Freshness SLA |
| **Container Infrastructure** | Multi-stage non-root Docker (`Dockerfile`) & Docker Compose (`docker-compose.yml`) |

---

## 5. Key Features

- **Pan-India Coverage**: Tracks 238 capitals and major cities across all 28 States and 8 Union Territories (`ingestion/cities_catalog.json`).
- **Idempotent Medallion Storage**: SHA-256 JSON deduplication in Bronze (`ON CONFLICT DO NOTHING`) and composite-key batch UPSERTs in Silver/Gold (`ON CONFLICT DO UPDATE`).
- **Decoupled 9-Task Airflow DAG**: Avoids re-calling external APIs on retry, supports historical archive backfills, enforces timeouts/retries, and emits Slack/webhook alerts.
- **dbt Core Modeling & Business Tests**: Staging views, incremental intermediate models, weighted city comparison ranks, heat-stress flags, monthly trends, and custom SQL integrity tests.
- **7-Section Weather Intelligence Platform**: Overview (6 interactive KPIs), Live Weather Snapshot (DB-backed), Historical Analysis (`archive` vs `forecast`), Location Comparison, Weather Trends (Play/Pause time-lapse), Data Quality, and Pipeline Monitoring (with animated SVG lineage & Data Freshness SLA).
- **Security & SRE Guardrails**: Automatic JSON/text log secret redaction, configurable `POSTGRES_SSLMODE`, SQLAlchemy bind parameters, least-privilege `dataflow_readonly` role, and graceful `SIGINT`/`SIGTERM` shutdown.

---

## 6. ETL Workflow

1. **Extract**: Batched/per-city calls to Open-Meteo for temperature, humidity, precipitation, rain, wind speed/direction, surface/MSL pressure, and WMO weather codes with Tenacity exponential backoff.
2. **Store Raw (Bronze)**: Atomic JSON snapshots (`data/bronze/`), optional Hive-partitioned S3 uploads (`raw/weather/year=.../month=.../day=.../location=.../weather_data.json`), and PostgreSQL `bronze.raw_weather_data`.
3. **Validate & Clean (Silver)**: UTC timestamp enforcement, missing-value gap interpolation (`ETL_INTERPOLATION_MAX_GAP_HOURS`), numeric range validation, derived thermal/wind metrics, and Parquet persistence.
4. **Load (Gold & 3NF)**: Transactional chunked batch UPSERTs (`execute_values`) into `silver.stg_weather`, `gold.fact_weather`, `gold.daily_weather_summary`, and normalized `public.weather_observations`.
5. **Audit & Model**: Records Bronze/Silver/Gold + `gold_data_freshness_sla` checks in `monitoring.data_quality_results`, runs `dbt build`, and generates structured run reports.

Deep dive: **[ETL_DOCUMENTATION.md](ETL_DOCUMENTATION.md)**

---

## 7. Database Schema

DATAFLOW preserves its **Medallion Warehouse** (`bronze`, `silver`, `gold`, `monitoring`) alongside **Alembic-managed 3NF tables** (`public.locations`, `public.pipeline_runs`, `public.weather_raw`, `public.weather_observations`, `public.ingestion_logs`):
- Strict `PRIMARY KEY`, `FOREIGN KEY`, `UNIQUE`, and domain `CHECK` constraints
- Covering analytical & lookup indexes on `(city_id, observation_date DESC)`, `(observed_at DESC)`, and `(run_id, status)`
- Read-only analytics role **`dataflow_readonly`** (`SELECT` on `gold` and `monitoring`)

Full ER diagram, constraints, and migration commands: **[DATABASE_SCHEMA.md](DATABASE_SCHEMA.md)**

---

## 8. Project Screenshots & UI Sections

**DataFlow – Weather Intelligence Platform** serves all analytical views from PostgreSQL and dbt Gold marts across 7 navigation tabs:

| Tab | Highlights |
| :--- | :--- |
| **1. Overview** | 6 animated KPI cards (`Avg/Max/Min Temp`, `Avg Humidity`, `Total Rainfall`, `Total Observations`), metric trajectory, India spatial geo map, CSV export |
| **2. Live Weather** | Latest stored PostgreSQL snapshot per city, WMO weather condition breakdown, city ledger, CSV export |
| **3. Historical Analysis** | `archive` vs `forecast` curves, daily min/max band + 7d moving average, day-over-day swings, rainfall histogram |
| **4. Location Comparison** | City temperature leaderboard, grouped Avg/Max wind speed analysis, climate matrix bubble chart, benchmark CSV |
| **5. Weather Trends** | Hourly/daily trends, monthly rollups (`mart_monthly_weather_trends`), rainy days, Play/Pause Time-Lapse evolution |
| **6. Data Quality** | Quality pass rate, layer/rule breakdown charts, filterable audit ledger (`monitoring.data_quality_results`) |
| **7. Pipeline Monitoring** | Animated SVG lineage banner, last run, current status, ingested rows, failures, Data Freshness SLA, execution logs |

> **Adding Screenshots for GitHub Showcase:** Save captured browser screenshots (`overview.png`, `live_weather.png`, `monitoring_lineage.png`, `airflow_dag.png`) under `docs/screenshots/` after launching `http://localhost:8501` and `http://localhost:8080`, then embed them directly below.

---

## 9. Installation Instructions (Local Development)

### Prerequisites
- **Git** (`2.x+`)
- **Docker Engine / Docker Desktop** + **Docker Compose v2+**
- **Python** (`3.11–3.13`)

### Setup Steps
```powershell
git clone https://github.com/Sushankmarathiya/Automated-Weather-Data-Engineering-Platform.git
cd Automated-Weather-Data-Engineering-Platform

# 1. Create local environment file (never commit .env)
Copy-Item .env.example .env

# 2. Create virtual environment and install pinned dependencies
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

On Linux / macOS:
```bash
cp .env.example .env
python3 -m venv .venv && source .venv/bin/activate
pip install --upgrade pip && pip install -r requirements.txt
```

---

## 10. Docker Setup (Full Containerized Stack)

Start **PostgreSQL (`postgres`)**, **Airflow Metadata DB (`airflow-metadata-db`)**, **Airflow Init (`airflow-init`)**, **Airflow Webserver & Scheduler**, **DataFlow App (`dataflow-app`)**, and **Streamlit (`streamlit`)**:

```powershell
docker compose up -d --build
docker compose ps
```

Service endpoints (bound to `127.0.0.1`):
- **Streamlit Dashboard**: `http://localhost:8501`
- **Apache Airflow UI**: `http://localhost:8080`
- **PostgreSQL Warehouse**: `127.0.0.1:5432` (`dataflow_dw`)
- **Optional LocalStack S3**: `docker compose --profile aws-local up -d localstack` (`127.0.0.1:4566`)

---

## 11. Airflow Setup

`airflow-init` automatically runs `airflow db migrate` and creates the admin user defined in `.env` (`_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`).

Trigger `weather_data_pipeline` (`@daily`, 9 tasks) manually via the Airflow UI (`http://localhost:8080`) or CLI:
```powershell
docker exec dataflow-airflow-scheduler airflow dags trigger weather_data_pipeline
```
Full DAG configuration & backfill guide: **[AIRFLOW_DOCUMENTATION.md](AIRFLOW_DOCUMENTATION.md)**

---

## 12. dbt Setup

Run dbt models and schema/business integrity tests against PostgreSQL:
```powershell
# Apply Alembic database migrations first (automatically run by dataflow-app in Docker)
.\.venv\Scripts\python.exe -m alembic upgrade head

# Run and test all staging, intermediate, and Gold mart models
.\.venv\Scripts\dbt.exe build --project-dir dbt_project --profiles-dir dbt_project
```
Full model & test reference: **[DBT_DOCUMENTATION.md](DBT_DOCUMENTATION.md)**

---

## 13. Streamlit Dashboard Setup

Inside Docker, Streamlit launches automatically at `http://localhost:8501`. To run locally against your running PostgreSQL container:
```powershell
.\.venv\Scripts\streamlit.exe run dashboard\app.py
```

---

## 14. AWS S3 Setup

Set `S3_ENABLED=true` and `S3_BUCKET_NAME` in `.env`. Production runtimes resolve IAM Roles automatically (no hardcoded keys), while local environments can use **LocalStack** (`--profile aws-local`) or fall back cleanly to `data/lake/`.

Complete bucket creation, lifecycle tiering, and IAM JSON policies: **[AWS_SETUP.md](AWS_SETUP.md)**

---

## 15. Environment Configuration

Copy [.env.example](.env.example) to `.env` and customize credentials before running:
- `POSTGRES_*`, `POSTGRES_SSLMODE` (`prefer` locally, `require` in managed cloud)
- `AIRFLOW_DB_*`, `_AIRFLOW_WWW_USER_*`, `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW_FAILURE_WEBHOOK_URL`
- `OPEN_METEO_*` (URLs, retries, timeout, hourly variables, forecast/past days)
- `S3_*` (`S3_ENABLED`, `S3_BUCKET_NAME`, `S3_ENDPOINT_URL`, `S3_FALLBACK_TO_LOCAL`)
- `DATA_FRESHNESS_MAX_LAG_HOURS`, `ETL_*`, `DBT_TARGET`, `LOG_FORMAT` (`text` or `json`)

---

## 16. Testing, Security, Cloud Deployment & Troubleshooting

- **Testing & Pytest Configuration**: See [TESTING.md](TESTING.md) and [pyproject.toml](pyproject.toml) (`pytest tests/ -m "not api" -v` for offline/DB runs; `pytest tests/ -v` for full live API + DB E2E).
- **Security Policy**: See [SECURITY.md](SECURITY.md) for log scrubbing, least-privilege DB roles, TLS, and container hardening.
- **Cloud Deployment Evaluation**: See [DEPLOYMENT.md](DEPLOYMENT.md) for realistic sizing across Streamlit, PostgreSQL, Airflow, and AWS S3.

### Common Troubleshooting
- **Open-Meteo DNS / timeout errors (`NameResolutionError` / `11001`)**: Check outbound internet access or run offline-safe tests via `pytest tests/ -m "not api" -v`.
- **Dashboard shows "dbt mart unavailable" fallback logs**: Run `dbt build --project-dir dbt_project --profiles-dir dbt_project` (or trigger the Airflow DAG) to materialize Gold marts.
- **Windows OneDrive file locking during Docker / Git operations**: Keep `.venv/` and `data/` untracked and pause sync briefly if renaming folders.

---

## 17. Future Improvements

- **CI/CD Pipeline (GitHub Actions)**: Automate `ruff` linting, static Docker config tests, and mocked/PostgreSQL service-container Pytest runs on every PR.
- **Kafka / Streaming Weather Alerts**: Add real-time threshold alerting (extreme heatwave or heavy rainfall spikes) using event streaming.
- **Prometheus + Grafana Exporter**: Expose Open-Meteo API latency histograms and Airflow task SLAs alongside PostgreSQL telemetry.
- **Partitioned Time-Series Pruning**: Migrate `weather_observations` to native PostgreSQL range partitioning by month as multi-year historical archives grow.
