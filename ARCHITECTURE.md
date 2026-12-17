# DATAFLOW — System Architecture

**DATAFLOW (Automated Weather Data Engineering Platform)** is an end-to-end, containerized data engineering platform built around the **Medallion Lakehouse Architecture (Bronze → Silver → Gold)**, **3NF PostgreSQL warehousing**, **Apache Airflow orchestration**, **dbt Core analytical modeling**, **AWS S3 data lake storage**, and an interactive **Streamlit + Plotly analytics interface**.

---

## 1. End-to-End Architecture Diagram

```mermaid
flowchart TB
    subgraph Source["External Data Source"]
        OM["Open-Meteo REST API\n(/v1/forecast & /v1/archive)\n238 Indian Cities (28 States + 8 UTs)"]
    end

    subgraph Orchestration["Orchestration (Docker: airflow-webserver + airflow-scheduler)"]
        AF["Apache Airflow 2.10.5\nDAG: weather_data_pipeline (@daily)\n9 Decoupled Tasks + Retries + Webhooks"]
        AFDB[("airflow-metadata-db\nPostgreSQL 16 (Isolated)")]
        AF <--> AFDB
    end

    subgraph Storage["Data Lake & Warehouse"]
        S3["AWS S3 Data Lake (or LocalStack / data/lake)\nraw/ -> processed/ -> analytics/\nSHA-256 + Content-MD5 Verified"]
        BRONZE[("Bronze Layer\nbronze.raw_weather_data\npublic.weather_raw + JSON")]
        SILVER[("Silver Layer\nsilver.stg_weather\nParquet + UTC Cleaned")]
        GOLD[("Gold Warehouse & 3NF Fact\ngold.dim_city, gold.fact_weather\npublic.locations, public.weather_observations")]
        MON[("Observability & Governance\nmonitoring.pipeline_execution_logs\nmonitoring.data_quality_results\npublic.pipeline_runs, ingestion_logs")]
    end

    subgraph Transform["Analytical Transformation"]
        DBT["dbt Core 1.11 + dbt-postgres\n(Isolated /opt/dbt_venv)\nStaging -> Intermediate -> Gold Marts + Tests"]
    end

    subgraph Presentation["Presentation Layer"]
        UI["Streamlit + Plotly\nDataFlow – Weather Intelligence Platform\n7 Sections • CSV Exports • SLA Monitoring"]
    end

    OM -->|"HTTPS + Tenacity Retries\nSchema & Coordinate Validation"| AF
    AF -->|"Immutable JSON"| S3
    AF -->|"Content-Hash Deduplication"| BRONZE
    BRONZE -->|"Pandas Cleaning & DQ Checks"| SILVER
    SILVER -->|"Chunked Batch UPSERT"| GOLD
    GOLD -->|"dbt build (Views, Incrementals, Marts)"| DBT
    DBT -->|"Gold Analytical Tables"| UI
    GOLD -->|"SQLAlchemy Parameterized Queries"| UI
    MON -->|"Freshness SLA & Audit Telemetry"| UI
```

---

## 2. Container & Network Topology (`docker-compose.yml`)

DATAFLOW separates runtime responsibilities across dedicated Docker networks and persistent volumes:

```mermaid
flowchart LR
    subgraph Frontend["dataflow-frontend (Bridge Network)"]
        WEB["airflow-webserver :8080\n(127.0.0.1:8080)"]
        ST["streamlit :8501\n(127.0.0.1:8501)"]
        APP["dataflow-app\n(Non-Root CLI / Alembic)"]
    end

    subgraph Backend["dataflow-backend (Bridge Network)"]
        PG[("postgres :5432\n(dataflow_dw)\nVol: postgres_data")]
        AFDB[("airflow-metadata-db\n(airflow)\nVol: airflow_db_data")]
        SCHED["airflow-scheduler\n(LocalExecutor)"]
        LS["localstack :4566\n(Profile: aws-local)"]
    end

    WEB --- PG
    WEB --- AFDB
    SCHED --- PG
    SCHED --- AFDB
    SCHED -. optional .-> LS
    ST --- PG
    APP --- PG
```

### Key Architectural Decisions

1. **Isolated Dependency Trees (`Dockerfile`)**
   - Apache Airflow `2.10.5` requires `SQLAlchemy < 2.0`, whereas the application stack (`SQLAlchemy~=2.1.10`, `alembic~=1.20.1`, `dbt-core~=1.11.17`, `pandas~=3.1.2`) runs on modern Python `3.13` / SQLAlchemy `2.x`.
   - `Dockerfile` isolates Airflow in its own `apache/airflow:2.10.5-python3.11` target while placing `dbt-core` and `dbt-postgres` in `/opt/dbt_venv/bin/dbt`, preventing dependency collisions.
2. **Metadata DB Isolation**
   - Airflow operational state lives in `airflow-metadata-db` with persistent volume `airflow_db_data`, completely isolated from warehouse workloads in `postgres` (`postgres_data`).
3. **Decoupled Task Staging in Airflow**
   - `extract_weather_data` fetches API payloads once and writes an atomic staging envelope to disk; `store_raw_data` reads it via XCom path so Airflow task retries never re-hammer external Open-Meteo endpoints unnecessarily.
4. **Database-Backed Analytics (No Live API Polling in UI)**
   - The Streamlit UI queries PostgreSQL warehouse tables and dbt Gold marts exclusively (`dashboard/queries.py`), keeping UI latency predictable and isolated from external API rate limits.

---

## 3. Codebase Module Responsibilities

| Module / Directory | Primary Responsibility | Key Files |
| :--- | :--- | :--- |
| `ingestion/` | Open-Meteo API client, Pydantic config, schema validation, log scrubbing, Bronze & S3 persistence | `api_client.py`, `config.py`, `validators.py`, `extract.py`, `raw_storage.py`, `s3_storage.py`, `logging_config.py`, `exceptions.py` |
| `transformation/` | Silver cleaning, UTC normalization, derived metrics, data quality rules, PostgreSQL batch UPSERTs, Airflow callables | `clean.py`, `validation.py`, `loader.py`, `transform.py`, `pipeline_tasks.py`, `config.py`, `exceptions.py` |
| `database/` | Pooled SQLAlchemy engine (`POSTGRES_SSLMODE`), transactions, schema DDL, 3NF ORM models, Alembic migrations, repository | `connection.py`, `schema.sql`, `init_databases.sh`, `models.py`, `repository.py`, `migrations/` |
| `dbt_project/` | SQL analytical transformations (`staging` → `intermediate` → `marts`) and dbt schema/business tests | `dbt_project.yml`, `profiles.yml`, `models/`, `macros/` |
| `airflow/` | Scheduled/manual 9-task DAG, backfill support, retry policies, and alert hooks | `dags/weather_data_pipeline.py` |
| `dashboard/` | Bright minimalist Streamlit UI, motion KPI/SVG lineage components, parameterized PostgreSQL queries | `app.py`, `queries.py`, `styles.py`, `components/motion_widgets.py` |
| `tests/` | Automated Pytest unit, API, S3, DB, ETL, dbt, Airflow DAG, Dashboard, Docker & SRE tests | `tests/test_*.py` |

For detailed design of each subsystem, see:
- [DATABASE_SCHEMA.md](DATABASE_SCHEMA.md)
- [ETL_DOCUMENTATION.md](ETL_DOCUMENTATION.md)
- [AIRFLOW_DOCUMENTATION.md](AIRFLOW_DOCUMENTATION.md)
- [DBT_DOCUMENTATION.md](DBT_DOCUMENTATION.md)
- [SECURITY.md](SECURITY.md)
- [DEPLOYMENT.md](DEPLOYMENT.md)
