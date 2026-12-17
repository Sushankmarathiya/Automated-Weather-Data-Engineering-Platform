# DATAFLOW — Apache Airflow Orchestration Documentation

Orchestration is powered by **Apache Airflow 2.10.5** (`LocalExecutor`) running in dedicated Docker containers (`airflow-webserver`, `airflow-scheduler`, and an isolated `airflow-metadata-db` PostgreSQL 16 database).

---

## 1. DAG Overview (`airflow/dags/weather_data_pipeline.py`)

| Property | Configuration |
| :--- | :--- |
| **DAG ID** | `weather_data_pipeline` |
| **Schedule** | `@daily` |
| **Catchup / Backfill** | `catchup=False` (supports explicit backfill intervals & `backfill: true` conf auto-switching to `archive` mode) |
| **Max Active Runs** | `1` (prevents overlapping warehouse writes) |
| **DAG Run Timeout** | `90 minutes` |
| **Task Retries** | `3` retries with exponential backoff (`retry_delay=5m`, `max_retry_delay=30m`) |
| **Failure Callbacks** | Emits structured error telemetry + posts optional Slack/JSON alert to `AIRFLOW_FAILURE_WEBHOOK_URL` + emails `AIRFLOW_ALERT_EMAILS` |

---

## 2. Nine-Task Pipeline Topology

```mermaid
flowchart LR
    T1["1. check_api_availability\n(5m timeout)"] --> T2["2. extract_weather_data\n(20m timeout)"]
    T2 --> T3["3. store_raw_data\n(15m timeout)"]
    T3 --> T4["4. validate_raw_data\n(10m timeout)"]
    T4 --> T5["5. transform_weather_data\n(20m timeout)"]
    T5 --> T6["6. load_postgresql\n(20m timeout)"]
    T6 --> T7["7. run_data_quality_checks\n(10m timeout)"]
    T7 --> T8["8. execute_dbt_models\n(20m timeout)"]
    T8 --> T9["9. generate_pipeline_report\n(10m timeout)"]
```

### Task Responsibilities (`transformation/pipeline_tasks.py`)

1. **`check_api_availability`**: Verifies PostgreSQL connectivity (`check_connection`) and Open-Meteo endpoint reachability before starting extraction.
2. **`extract_weather_data`**: Resolves target cities (`DEFAULT: 238 tracked Indian cities`), calls Open-Meteo once, and writes payloads to an atomic staging file keyed by sanitized `run_id`. On retry, **reuses the existing staging file** rather than repeating API requests.
3. **`store_raw_data`**: Reads `staging_file_path` from XCom, uploads partitioned raw JSON to S3/LocalStack (if enabled, with `data/lake/` fallback), and persists SHA-256 deduplicated records into `bronze.raw_weather_data`.
4. **`validate_raw_data`**: Executes Bronze schema validation checks and logs outcomes into `monitoring.data_quality_results`.
5. **`transform_weather_data`**: Cleans Bronze JSON via Pandas, standardizes timestamps to UTC, interpolates bounded gaps, computes derived metrics, writes atomic Silver Parquet + S3 `processed/`, and returns `silver_file_path`.
6. **`load_postgresql`**: Batch-UPSERTs `silver.stg_weather`, populates `gold.fact_weather` & `gold.daily_weather_summary`, and syncs normalized 3NF tables (`weather_observations`).
7. **`run_data_quality_checks`**: Validates warehouse integrity (city coverage, non-null FKs, zero duplicate natural keys, numeric bounds) and records the `gold_data_freshness_sla` lag check (`DATA_FRESHNESS_MAX_LAG_HOURS`).
8. **`execute_dbt_models`**: Invokes `/opt/dbt_venv/bin/dbt build` inside the isolated virtualenv so `dbt-core` executes staging views, intermediate incrementals, Gold marts, and all schema/singular tests cleanly alongside Airflow (`SQLAlchemy < 2.0`).
9. **`generate_pipeline_report`**: Summarizes task durations, row counts, DQ outcomes, and Gold mart totals into `logs/pipeline_report_<run_id>.json` (plus S3 `analytics/` upload if enabled) and updates normalized `pipeline_runs` telemetry.

---

## 3. Manual Trigger & Backfill Parameters

When triggering `weather_data_pipeline` manually in the Airflow UI (`http://localhost:8080`) or CLI, pass optional `Params` / `conf`:

```json
{
  "mode": "archive",
  "cities": ["Delhi", "Mumbai", "Bengaluru", "Chennai", "Hyderabad", "Kolkata"],
  "start_date": "2026-12-01",
  "end_date": "2026-12-07",
  "backfill": true
}
```

### Useful Airflow CLI Commands (Docker)

```powershell
# Check DAG parse errors
docker exec dataflow-airflow-scheduler airflow dags list-import-errors

# Trigger a manual forecast run
docker exec dataflow-airflow-scheduler airflow dags trigger weather_data_pipeline

# Backfill an archive date window
docker exec dataflow-airflow-scheduler airflow dags backfill weather_data_pipeline --start-date 2026-12-01 --end-date 2026-12-05
```
