# DATAFLOW Testing & Verification Guide

This document explains the automated test suite configured in [pyproject.toml](pyproject.toml) (`[tool.pytest.ini_options]`) across unit, API, database, ETL, dbt, dashboard, Docker, and SRE layers.

---

## 1. Test Categories & Suites

| Suite File | Coverage | External Dependencies Required |
| :--- | :--- | :--- |
| [tests/test_ingestion.py](tests/test_ingestion.py) | Open-Meteo config, retries/backoff, HTTP 400/503/timeout handling, Bronze JSON idempotency, URL redaction | Unit mocks (live integration test marked `@pytest.mark.integration`) |
| [tests/test_api_integration.py](tests/test_api_integration.py) | Live Open-Meteo `/v1/forecast` HTTP contract & schema validation | Internet access to `api.open-meteo.com` (`@pytest.mark.api`, skips cleanly if offline) |
| [tests/test_s3_data_lake.py](tests/test_s3_data_lake.py) | Partitioned S3 layout, upload validation, retry & local fallback behavior | Mocked S3 / optional LocalStack (`@pytest.mark.integration`) |
| [tests/test_database.py](tests/test_database.py) | `DatabaseConfig` env/SSL parsing, engine pooling, schema initialization, constraints & sessions | Live PostgreSQL (`@pytest.mark.integration`) |
| [tests/test_normalized_db.py](tests/test_normalized_db.py) | 3NF ORM models (`locations`, `weather_raw`, `weather_observations`, `pipeline_runs`, `ingestion_logs`), Alembic migrations, idempotent UPSERTs | Live PostgreSQL (`@pytest.mark.integration`) |
| [tests/test_transformation.py](tests/test_transformation.py) | Raw validation, Silver cleaning/dedup/UTC normalization, Parquet roundtrip, Gold load idempotency | Live PostgreSQL (`@pytest.mark.integration`) |
| [tests/test_etl_pipeline.py](tests/test_etl_pipeline.py) | ETL exception hierarchy, derived metrics, DQ checks, rollback behavior, full local ETL flow | Live PostgreSQL (`@pytest.mark.integration`) |
| [tests/test_airflow_dag.py](tests/test_airflow_dag.py) | 9-task `weather_data_pipeline` topology, backfill date resolution, retry API-reuse guard, failure webhooks, 9-task E2E flow | Live PostgreSQL + dbt (`@pytest.mark.integration`) |
| [tests/test_dbt.py](tests/test_dbt.py) | dbt project structure/parse, `dbt run` / `dbt build` & schema/singular tests | Live PostgreSQL + dbt CLI (`@pytest.mark.dbt` / `@pytest.mark.integration`) |
| [tests/test_dashboard.py](tests/test_dashboard.py) | Streamlit compilation, bright Plotly wrappers, 7 dashboard sections, dbt mart fallbacks, pipeline status KPIs | Live PostgreSQL (`@pytest.mark.integration`) |
| [tests/test_docker_config.py](tests/test_docker_config.py) | `Dockerfile` multi-stage/non-root checks, `docker-compose.yml` service/network/healthcheck/port checks, zero hardcoded secrets | Offline static validation |
| [tests/test_sre_reliability_security.py](tests/test_sre_reliability_security.py) | `pyproject.toml` config, log secret redaction (JSON & text), `POSTGRES_SSLMODE`, SQL bind parameters, Data Freshness SLA, graceful shutdown signals | Offline unit validation |

---

## 2. Running Tests (PowerShell)

Ensure your virtual environment is activated or reference `.\.venv\Scripts\python.exe` directly:

### Fast Offline Unit & Security Suite (No DB / Network Required)
```powershell
cd C:\Users\susha\OneDrive\Desktop\Automated-Weather-Data-Engineering-Platform
.\.venv\Scripts\python.exe -m pytest tests/ -m "not integration and not api" -v
```

### Targeted Dashboard & SRE Suites
```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_dashboard.py tests/test_sre_reliability_security.py tests/test_docker_config.py -v
```

### Live Open-Meteo API Contract Test
```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_api_integration.py -v
```

### Full Suite (Unit + PostgreSQL Integration + dbt + ETL + Airflow DAG + Dashboard)
Make sure PostgreSQL is healthy first (`docker compose ps` or `docker compose up -d postgres`):
```powershell
.\.venv\Scripts\python.exe -m pytest tests/ -v
```

### Standalone dbt Core Execution & Tests
```powershell
.\.venv\Scripts\dbt.exe build --project-dir dbt_project --profiles-dir dbt_project
```

---

## 3. Container Stack Health Verification
```powershell
docker compose up -d --build
docker compose ps
```
Expected healthy services: `postgres`, `airflow-metadata-db`, `airflow-webserver`, `airflow-scheduler`, `dataflow-app`, `streamlit` (with `airflow-init` exited `0`).
