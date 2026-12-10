# DATAFLOW — Automated End-to-End Weather Data Engineering Platform

DATAFLOW is a production-grade, end-to-end Data Engineering platform that automates weather data ingestion, validation, cleaning, warehousing, dimensional modeling, data quality auditing, workflow orchestration, and interactive analytics for **238 Indian capitals and major cities across all 28 States and 8 Union Territories**.

---

## Architecture Overview

DATAFLOW implements a **Medallion Architecture (Bronze -> Silver -> Gold)** backed by PostgreSQL, orchestrated by Apache Airflow, transformed and tested with dbt Core, and visualized through Streamlit and Plotly.

```mermaid
flowchart LR
    API["Open-Meteo API (Forecast & Archive)"] -->|"Python Ingestion (Retries & Idempotency)"| BRONZE["Bronze Layer (Raw JSON + raw_weather_data)"]
    BRONZE -->|"Cleaning, Validation & Normalization"| SILVER["Silver Layer (stg_weather + Silver Files)"]
    SILVER -->|"PostgreSQL Load (Upsert)"| DW["PostgreSQL Warehouse (dim_city, fact_weather)"]
    DW -->|"dbt Core (Staging -> Intermediate -> Marts)"| GOLD["Gold Layer (daily_weather_summary & Trends)"]
    GOLD -->|"Interactive Analytics & Monitoring"| UI["Streamlit + Plotly Dashboard"]
    AF["Apache Airflow (weather_data_pipeline DAG)"] -.->|"Orchestrates & Logs"| BRONZE
    AF -.->|"Orchestrates & Logs"| SILVER
    AF -.->|"Orchestrates & Logs"| DW
    AF -.->|"Orchestrates & Logs"| GOLD
```

### 1. Data Source — Open-Meteo API
- **Cities Tracked**: **238 cities across all 28 Indian States and 8 Union Territories** (centralized in [ingestion/cities_catalog.json](file:///c:/Users/susha/OneDrive/Desktop/DataFlow/ingestion/cities_catalog.json), including `Delhi`, `New Delhi`, `Mumbai`, `Bengaluru`, `Chennai`, `Hyderabad`, `Kolkata`, and every state/UT capital & major city).
- **Metrics Extracted**: Temperature (`temperature_2m`), Relative Humidity (`relative_humidity_2m`), Precipitation (`precipitation`), Wind Speed (`wind_speed_10m`), Weather Code (`weather_code`), Timestamp (`time`), Latitude, Longitude, and City Name.
- **Modes**: Supports batched **forecast** (`/v1/forecast`) and **historical archive** (`/v1/archive`) endpoints via centralized configuration.

### 2. Three-Layer Medallion Architecture
| Layer | Purpose | Storage & Artifacts |
| :--- | :--- | :--- |
| **Bronze (Raw)** | Preserve immutable source truth for replayability and audit | Raw API JSON snapshots in `data/bronze/` and `raw_weather_data` table with extraction timestamps and source metadata |
| **Silver (Cleaned & Conformed)** | Clean records, handle missing values, deduplicate, enforce UTC timestamps, validate types, and normalize city attributes | Validated records in `data/silver/` and `stg_weather` table |
| **Gold (Analytics-Ready)** | Dimensional & aggregated marts for BI and trend analysis | `dim_city`, `fact_weather`, `daily_weather_summary`, and monthly/city-level dbt marts |

### 3. Warehouse & Observability Tables (PostgreSQL)
- **Data Tables**: `raw_weather_data`, `stg_weather`, `dim_city`, `fact_weather`, `daily_weather_summary`
- **Operational & Governance Tables**: `pipeline_execution_logs`, `data_quality_results`
- **Integrity**: Enforced via primary keys, foreign keys, unique natural keys (for idempotent upserts), check constraints, and indexes.

### 4. Orchestration — Apache Airflow (`weather_data_pipeline`)
Daily scheduled and manually triggerable DAG executing seven sequential tasks with retries, structured logging, and status tracking:
1. `extract_weather_data`
2. `validate_raw_data`
3. `transform_weather_data`
4. `load_to_postgres`
5. `run_dbt_models`
6. `run_data_quality_checks`
7. `generate_pipeline_report`

### 5. Transformation & Testing — dbt Core (`dbt-postgres`)
- **Staging models**: Clean column naming, casting, and source freshness references.
- **Intermediate models**: City-level joins, derived weather classifications, and rolling metrics.
- **Mart models**: Daily and monthly temperature, humidity, wind, and precipitation summaries.
- **Automated Tests**: `unique`, `not_null`, `relationships`, and custom data quality assertions.

### 6. Analytics & Monitoring — Streamlit + Plotly
- **Overview**: Total weather records, tracked cities, latest ingestion timestamp, pipeline success rate, and average temperature.
- **Weather Analytics**: Interactive temperature trends, humidity trends, rainfall analysis, wind speed comparisons, and cross-city comparisons.
- **Data Engineering Monitoring**: Pipeline run history, success vs. failure counts, records extracted/processed, and data quality check outcomes.

---

## Dependency Compatibility Strategy

DATAFLOW isolates conflicting Python dependency trees intentionally:
- **ETL, dbt, Dashboard & Tests (`requirements.txt`)**: Targets **Python 3.11** inside Docker (and supports **Python 3.11–3.13** locally) with `SQLAlchemy >= 2.0.35`, `pandas >= 2.2.3`, `dbt-core >= 1.10.0`, `dbt-postgres >= 1.10.0`, `streamlit >= 1.45.0`, `plotly >= 5.24.0`, and `pytest >= 8.3.0`.
- **Apache Airflow (`apache/airflow:2.10.5-python3.11`)**: Airflow 2.10.x requires `SQLAlchemy < 2.0`. Running Airflow in its official Python 3.11 container with official Airflow constraints—and invoking `dbt` inside an isolated virtualenv—prevents `SQLAlchemy`, `pydantic`, and `protobuf` resolution conflicts.

---

## Project Structure

```text
Automated-Weather-Data-Engineering-Platform/
├── airflow/
│   └── dags/                  # Airflow DAG definitions (weather_data_pipeline)
├── ingestion/                 # Open-Meteo API client, extraction & Bronze storage
├── transformation/            # Cleaning, validation & Silver transformations
├── database/                  # SQLAlchemy connection manager & PostgreSQL DDL
├── dbt_project/
│   └── models/
│       ├── staging/           # dbt staging models
│       ├── intermediate/      # dbt intermediate models
│       └── marts/             # dbt analytics marts
├── dashboard/                 # Streamlit + Plotly analytics application
├── tests/                     # Unit, data quality & integration tests (Pytest)
├── data/
│   ├── bronze/                # Raw immutable JSON payloads
│   └── silver/                # Cleaned & validated datasets
├── logs/                      # Application and ETL runtime logs
├── Dockerfile                 # Application container definition
├── docker-compose.yml         # Multi-service orchestration (Postgres, Airflow, Streamlit)
├── requirements.txt           # Core Python dependencies
├── .env.example               # Environment variable template
├── .gitignore                 # Git exclusion rules
└── README.md                  # Architecture & setup documentation
```

---

## Prerequisites & Installation

### Prerequisites
- **Git** (`2.x+`)
- **Docker** (`24.x+`) and **Docker Compose** (`docker-compose v2+` or `v5+`)
- **Python** (`3.11` recommended in containers; `3.11–3.13` supported for local ETL/dbt/Streamlit development)

### 1. Clone and Configure Environment Variables
```powershell
git clone https://github.com/Sushankmarathiya/Automated-Weather-Data-Engineering-Platform.git
cd Automated-Weather-Data-Engineering-Platform
Copy-Item .env.example .env
```
Open `.env` and replace all `change_me_*` placeholders with secure local credentials and a generated Airflow Fernet key:
```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Local Python Virtual Environment Setup (For ETL, dbt & Tests)
Using a dedicated virtual environment keeps your global Python installation clean:
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

On Linux / macOS:
```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Docker Compose Stack (PostgreSQL, Apache Airflow & Streamlit)
Ensure `.env` exists (copied from `.env.example`) and Docker Desktop is running, then build and start the full containerized platform:
```powershell
docker-compose up -d --build
```
Once healthy, access the services locally:
- **Streamlit Analytics Dashboard**: `http://localhost:8501`
- **Apache Airflow UI**: `http://localhost:8080` (credentials from `.env`: `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`)
- **PostgreSQL Warehouse**: `localhost:5432` (database `dataflow_dw`)

To trigger the full 7-task pipeline manually via Airflow CLI inside Docker:
```powershell
docker exec dataflow-airflow-scheduler airflow dags test weather_data_pipeline 2026-12-08
```

---

## Development Roadmap

- **Phase 1 (Complete)**: Environment audit, dependency compatibility check, directory scaffold, `.env.example`, `.gitignore`, `requirements.txt`, and architecture documentation.
- **Phase 2 (Complete)**: PostgreSQL database schema (`database/schema.sql`), connection/session layer (`database/connection.py`), and database unit & integration tests (`tests/test_database.py`).
- **Phase 3 (Complete)**: Open-Meteo API client (`ingestion/api_client.py`), Bronze JSON & PostgreSQL storage (`ingestion/raw_storage.py`), extraction CLI (`ingestion/extract.py`), and ingestion tests (`tests/test_ingestion.py`).
- **Phase 4 (Complete)**: Silver validation (`transformation/validation.py`), cleaning & normalization (`transformation/clean.py`), Parquet & idempotent PostgreSQL loading (`transformation/transform.py`), and transformation tests (`tests/test_transformation.py`).
- **Phase 5 (Complete)**: dbt Core project (`dbt_project/`), staging/intermediate/mart models, schema & singular tests, and `tests/test_dbt.py`.
- **Phase 6 (Complete)**: Apache Airflow DAG `weather_data_pipeline` ([airflow/dags/weather_data_pipeline.py](file:///c:/Users/susha/OneDrive/Desktop/DataFlow/airflow/dags/weather_data_pipeline.py)), reusable task handlers (`transformation/pipeline_tasks.py`), and DAG/pipeline tests (`tests/test_airflow_dag.py`).
- **Phase 7 (Complete)**: Multi-target Docker & Docker Compose stack (`Dockerfile`, `docker-compose.yml`, `.dockerignore`, `database/init_databases.sh`).
- **Phase 8 (Complete)**: Streamlit + Plotly analytics & monitoring dashboard ([dashboard/app.py](file:///c:/Users/susha/OneDrive/Desktop/DataFlow/dashboard/app.py), [dashboard/queries.py](file:///c:/Users/susha/OneDrive/Desktop/DataFlow/dashboard/queries.py)) and tests (`tests/test_dashboard.py`).
- **Phase 9 (Complete)**: Full Pytest suite across unit, validation, database, dbt, dashboard, and end-to-end pipeline integration tests (`tests/`).
