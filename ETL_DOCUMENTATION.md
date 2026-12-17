# DATAFLOW — Python ETL Pipeline Documentation

The Python ETL engine in `ingestion/` and `transformation/` implements an idempotent, modular **Extract → Validate → Transform → Load** architecture capable of running locally via CLI or orchestrated task-by-task via Apache Airflow.

---

## 1. ETL Data Flow

```text
Open-Meteo API (/v1/forecast, /v1/archive)
   │
   ▼  [ingestion/api_client.py + ingestion/validators.py]
      • Exponential backoff retries (tenacity) on 429/5xx/timeouts
      • Batch extraction for > 6 cities, per-city fallback on failure
      • Schema, timestamp, coordinate & numeric JSON validation
   │
   ▼  [ingestion/raw_storage.py + ingestion/s3_storage.py]
      • Immutable Bronze JSON saved atomically (data/bronze/)
      • Partitioned upload to S3 (raw/weather/year=.../month=.../day=.../location=.../)
      • SHA-256 payload deduplication into bronze.raw_weather_data & public.weather_raw
   │
   ▼  [transformation/validation.py + transformation/clean.py]
      • Raw Bronze schema assertions -> ValidationReport persisted to monitoring.data_quality_results
      • UTC timestamp parsing, deduplication on (city_name, observed_at, data_type)
      • Bounded linear time-gap interpolation (ETL_INTERPOLATION_MAX_GAP_HOURS)
      • Derived metrics: diurnal range, comfort band, wind chill, rain flag, WMO condition
      • Silver validation (bounds on temperature, humidity >= 0, non-null location keys)
   │
   ▼  [transformation/loader.py + database/repository.py]
      • Atomic Parquet export (data/silver/ + S3 processed/)
      • Chunked PostgreSQL UPSERTs:
          - silver.stg_weather
          - gold.fact_weather
          - gold.daily_weather_summary
          - public.weather_observations & public.pipeline_runs
```

---

## 2. Module Reference

### Extraction Layer (`ingestion/`)
| Module | Responsibility |
| :--- | :--- |
| `ingestion/config.py` | Loads centralized `OpenMeteoConfig` & `S3DataLakeConfig` from `.env`; manages 238-city catalog (`cities_catalog.json`) with alias resolution (`Bangalore` → `Bengaluru`); implements `redact_url()`. |
| `ingestion/api_client.py` | Thread-safe `requests.Session` client with configurable timeouts (`OPEN_METEO_TIMEOUT_SECONDS`), retry loops (`OPEN_METEO_MAX_RETRIES`, exponential backoff + `Retry-After` respect), and batch endpoint support. |
| `ingestion/validators.py` | Validates HTTP status codes, JSON structure, WMO codes (`WMO_WEATHER_CODES`), coordinates within tolerance, and hourly array length alignment. |
| `ingestion/raw_storage.py` | Computes deterministic SHA-256 payload hashes and performs atomic `.tmp -> replace` JSON snapshots + idempotent DB inserts (`ON CONFLICT DO NOTHING`). |
| `ingestion/s3_storage.py` | Boto3 Hive-partitioned S3 storage (`raw`, `processed`, `analytics`) with `ContentMD5` + `head_object` upload checks, retries, and atomic `data/lake/` fallback. |
| `ingestion/extract.py` | Coordinates multi-city extraction across `forecast`, `archive`, or `both` modes (`extract_weather_data`). |
| `ingestion/logging_config.py` | Configures rotating console + file loggers (`logs/dataflow.log`) supporting `LOG_FORMAT=text|json` with automatic credential/token redaction. |

### Transformation & Load Layer (`transformation/`)
| Module | Responsibility |
| :--- | :--- |
| `transformation/config.py` | `ETLConfig` validated via Pydantic (`ETL_DB_BATCH_SIZE`, `ETL_INTERPOLATION_MAX_GAP_HOURS`, `ETL_MAX_MISSING_PCT_WARN`, `ETL_SYNC_NORMALIZED_SCHEMA`). |
| `transformation/clean.py` | Converts Bronze JSON arrays into typed Pandas DataFrames, normalizes timestamps to UTC, enforces domain bounds, deduplicates records, and computes derived weather metrics. |
| `transformation/validation.py` | Evaluates Bronze & Silver data quality rules (missing values, duplicates, invalid temperatures `[-90, 65]`, negative humidity/rain, malformed timestamps, missing city IDs) and logs outcomes to `monitoring.data_quality_results`. |
| `transformation/loader.py` | Executes atomic Parquet writes and transactional `psycopg2.extras.execute_values` / SQLAlchemy `ON CONFLICT DO UPDATE` UPSERTs with automatic rollback on errors. |
| `transformation/transform.py` | CLI & Python coordinator (`run_etl_pipeline`, `transform_and_load`) with `SIGINT`/`SIGTERM` graceful shutdown handlers and `reset_engine()` pool cleanup. |
| `transformation/exceptions.py` | Structured domain exceptions (`ETLError`, `TransformationError`, `LoadError`, `DataValidationError`). |

---

## 3. Running the ETL Pipeline Locally

### Full End-to-End Forecast Run (Default Cities)
```powershell
.\.venv\Scripts\python.exe -m transformation.transform --full-pipeline --mode forecast
```

### Targeted Cities or Historical Archive Backfill
```powershell
# Specific cities (forecast)
.\.venv\Scripts\python.exe -m transformation.transform --full-pipeline --cities Delhi Mumbai Bengaluru Chennai Hyderabad Kolkata --mode forecast

# Historical date range (archive)
.\.venv\Scripts\python.exe -m transformation.transform --full-pipeline --cities Delhi Mumbai --mode archive --start-date 2026-12-01 --end-date 2026-12-10

# Transform & load already-extracted Bronze records without calling Open-Meteo
.\.venv\Scripts\python.exe -m transformation.transform --source-run-id <run_id>
```

---

## 4. Idempotency & Error Recovery

- **Bronze Deduplication**: Repeated extractions producing identical JSON content hit `uq_raw_weather_payload_hash` (`ON CONFLICT DO NOTHING`) and return the existing `raw_id`.
- **Silver & Gold UPSERTs**: Silver (`uq_stg_weather_city_time_type`), Gold (`uq_fact_weather_city_time_type`), and Normalized (`uq_weather_obs_loc_time_type`) tables perform deterministic batch deduplication in Pandas before issuing PostgreSQL `ON CONFLICT DO UPDATE`. Re-running a batch never inserts duplicate observations.
- **Transactional Rollback**: All multi-row PostgreSQL batches execute inside explicit transactions (`get_connection()` / `raw_conn.commit()` + `rollback()` on exception), ensuring partial loads cannot corrupt warehouse state.
- **Graceful Shutdown**: `install_graceful_shutdown_handlers()` catches `SIGINT`/`SIGTERM` in CLI execution and calls `reset_engine()` in `finally:` so database connections close cleanly.
