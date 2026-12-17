# DATAFLOW Security Architecture & Hardening Guide

This document describes the security controls implemented across the **DataFlow – Weather Intelligence Platform** (`Automated-Weather-Data-Engineering-Platform`).

---

## 1. Secrets & Configuration Management

- **Environment-Driven Configuration**: All credentials, endpoints, pool parameters, and keys are loaded from environment variables (`.env` locally via `python-dotenv` with `override=False`, or container env injection in [docker-compose.yml](docker-compose.yml)).
- **No Hardcoded Secrets**: Neither source modules nor [Dockerfile](Dockerfile) / [docker-compose.yml](docker-compose.yml) embed plaintext database passwords, API keys, AWS keys, or Fernet keys.
- **Exclusion from Git & Docker Builds**:
  - `.gitignore` excludes `.env`, `.venv/`, local Bronze/Silver/Lake artifacts, and logs.
  - `.dockerignore` excludes `.env`, `.env.*` (except `.env.example`), `.git/`, `.github/`, local virtualenvs, and local runtime artifacts so secrets are never baked into image layers.
- **Credential Masking & Log Redaction**:
  - [`DatabaseConfig.masked_url()`](database/connection.py) renders SQLAlchemy URLs with passwords hidden (`hide_password=True`).
  - [`redact_url()`](ingestion/config.py) masks query parameters such as `apikey`, `api_key`, `token`, and `password`.
  - [`JsonLogFormatter` and `StructuredTextFormatter`](ingestion/logging_config.py) automatically scrub embedded URI credentials (`://user:***@`), query tokens, AWS `AKIA`/`ASIA` access keys, and sensitive `structured_fields` keys (`password`, `secret`, `token`, `api_key`, `webhook_url`, `fernet_key`) before writing to stdout or rotating files (`logs/dataflow.log`).

---

## 2. SQL Injection Prevention & Input Validation

- **Strict Bind Parameterization**: Every SQL query across [`database/connection.py`](database/connection.py), [`database/repository.py`](database/repository.py), [`transformation/loader.py`](transformation/loader.py), [`transformation/pipeline_tasks.py`](transformation/pipeline_tasks.py), and [`dashboard/queries.py`](dashboard/queries.py) passes user/filter values exclusively via SQLAlchemy bound parameters (`:city`, `ANY(:cities)`, `:start_date`, `:end_date`, `:limit`) or `psycopg2` `%s` bind placeholders—never via string interpolation of user inputs.
- **Multi-Layer Schema & Domain Validation**:
  - **Configuration Validation**: Pydantic models (`DatabaseConfig`, `OpenMeteoConfig`, `S3DataLakeConfig`, `ETLConfig`) enforce types, numeric bounds, valid `POSTGRES_SSLMODE` values, and non-empty required settings.
  - **Ingestion Payload Validation**: [`OpenMeteoResponseValidator`](ingestion/validators.py) verifies payload structure, coordinates, required variables, array lengths, and timestamps before Bronze storage.
  - **PostgreSQL Constraints**: [`database/schema.sql`](database/schema.sql) and [`database/models.py`](database/models.py) enforce `CHECK` constraints (latitude `[-90, 90]`, longitude `[-180, 180]`, temperature `[-90, 65]`, humidity `[0, 100]`, non-negative precipitation/wind speed, valid `endpoint_type`/`data_type`/`status`), `FOREIGN KEY` constraints, and `UNIQUE` natural keys.

---

## 3. PostgreSQL Transport Security & Access Control

- **Configurable TLS (`POSTGRES_SSLMODE`)**: [`DatabaseConfig`](database/connection.py) validates and passes `sslmode` (`disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`) into `psycopg2` connection arguments. Set `POSTGRES_SSLMODE=require` or `verify-full` for managed cloud PostgreSQL deployments.
- **Statement Timeouts**: `POSTGRES_STATEMENT_TIMEOUT_MS` (default `60000` ms) limits runaway analytical queries against the warehouse.
- **Database & Network Isolation**:
  - [`docker-compose.yml`](docker-compose.yml) separates Apache Airflow metadata (`airflow-metadata-db`) from the analytical warehouse (`postgres`).
  - Host ports bind strictly to `127.0.0.1` (`5432`, `8080`, `8501`, `4566`); `airflow-metadata-db` exposes no host port.
  - Services are segmented across `dataflow-backend` (DBs, scheduler, worker logic) and `dataflow-frontend` (Airflow webserver, Streamlit UI).
- **Least-Privilege Read-Only Role**: [`database/schema.sql`](database/schema.sql) idempotently provisions `dataflow_readonly` (`NOLOGIN`, `SELECT` on `gold` and `monitoring` schemas only, wrapped in an `insufficient_privilege` exception handler for restricted managed Postgres environments).

---

## 4. Container & Cloud Security

- **Non-Root Container Execution**:
  - The `app` image in [Dockerfile](Dockerfile) runs as non-root `USER dataflow` (UID `10001`, GID `0`).
  - Airflow containers run under non-root Airflow UID (`AIRFLOW_UID`, default `50000`).
- **AWS S3 Credentials & Encryption**:
  - [`S3DataLakeConfig`](ingestion/config.py) relies on standard AWS SDK credential resolution (IAM roles/instance profiles or environment variables) with server-side encryption configurable via `S3_SSE_ALGORITHM=AES256`.

---

## 5. Production Pre-Deployment Checklist

Before deploying outside localhost development:
1. Replace all placeholder passwords in `.env` (`POSTGRES_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `_AIRFLOW_WWW_USER_PASSWORD`, `AIRFLOW__WEBSERVER__SECRET_KEY`).
2. Generate and set a real `AIRFLOW__CORE__FERNET_KEY`:
   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```
3. Set `POSTGRES_SSLMODE=require` (or `verify-full`) when connecting to managed PostgreSQL.
4. Set `LOG_FORMAT=json` for centralized log aggregation and `ENVIRONMENT=production`.
5. Bind Streamlit and Airflow behind an authenticated HTTPS reverse proxy if exposing beyond `127.0.0.1`.
