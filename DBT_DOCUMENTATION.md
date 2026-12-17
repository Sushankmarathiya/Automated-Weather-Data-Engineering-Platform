# DATAFLOW — dbt Core Analytics Transformation Documentation

Analytical transformations are implemented with **dbt Core 1.11 (`dbt-postgres`)** inside [`dbt_project/`](dbt_project/), transforming PostgreSQL Silver/Gold/Normalized records into analytics-ready Gold tables consumed directly by the Streamlit dashboard.

---

## 1. Configuration & Schema Strategy

- **Project Config ([`dbt_project/dbt_project.yml`](dbt_project/dbt_project.yml))**:
  - `staging` → Materialized as **Views** in `dbt_staging`
  - `intermediate` → Materialized as **Views** (or **Incremental** tables) in `dbt_intermediate`
  - `marts` → Materialized as **Tables** / **Incremental** models in `gold`
- **Custom Schema Resolution ([`dbt_project/macros/generate_schema_name.sql`](dbt_project/macros/generate_schema_name.sql))**: Prevents default `target_schema + custom_schema` prefixing (`gold_gold`), writing marts cleanly to `gold.*`.
- **Profiles ([`dbt_project/profiles.yml`](dbt_project/profiles.yml))**: Uses strictly environment variables (`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`) across `dev` (local) and `docker` targets controlled by `DBT_TARGET`.

---

## 2. Model Lineage (`Staging -> Intermediate -> Marts`)

```mermaid
flowchart LR
    SRC1["Source: silver.stg_weather"] --> STG2["stg_weather_observations\n(View)"]
    SRC2["Source: gold.dim_city"] --> STG1["stg_cities\n(View)"]
    SRC2 --> STG3["stg_locations\n(View)"]
    STG1 --> INT1["int_weather_enriched\n(View)"]
    STG2 --> INT1
    STG2 --> INT2["int_location_weather\n(View)"]
    STG3 --> INT2
    INT2 --> INT3["int_daily_weather\n(Incremental: delete+insert)"]
    INT3 --> M1["mart_daily_temperature\n(Incremental)"]
    INT3 --> M2["mart_weather_summary\n(Incremental)"]
    INT3 --> M3["mart_location_comparison\n(Table)"]
    INT3 --> M4["mart_monthly_weather_trends\n(Table)"]
    INT1 --> M5["mart_daily_city_weather\n(Table)"]
    M5 --> M6["mart_monthly_city_weather\n(Table)"]
    M5 --> M7["mart_city_weather_trends\n(Table)"]
```

### Model Catalog

| Layer | Model | Materialization | Key Purpose & Metrics |
| :--- | :--- | :--- | :--- |
| **Staging** | `stg_cities`, `stg_locations` | `view` | Canonical city & Union Territory attributes plus `city_slug` aligned with S3 partitions |
| **Staging** | `stg_weather_observations` | `view` | Standardized UTC calendar fields (`observation_date`, `observation_month`), `MD5` surrogate key |
| **Intermediate** | `int_weather_enriched` | `view` | Hourly observations enriched with WMO labels, rain flags, thermal comfort bands, 24h rolling averages |
| **Intermediate** | `int_location_weather` | `view` | Joins `stg_weather_observations` + `stg_locations` with comfort & Beaufort-style wind categories |
| **Intermediate** | `int_daily_weather` | `incremental` (`delete+insert`) | Daily city aggregates (`avg`/`min`/`max` temp, `temp_range_c`, `rainy_hours_count`, dominant condition) with 2-day lookback window |
| **Marts (Gold)** | `mart_daily_temperature` | `incremental` (`delete+insert`) | Daily temperature analytics, `diurnal_temp_range_c`, `temp_7d_moving_avg_c`, `day_over_day_temp_delta_c`, `heat_stress_flag` |
| **Marts (Gold)** | `mart_weather_summary` | `incremental` (`delete+insert`) | Comprehensive daily summary of temperature, humidity, rainfall, max gust, and dominant weather |
| **Marts (Gold)** | `mart_location_comparison` | `table` | Cross-city weighted benchmarks with `hottest_city_rank`, `wettest_city_rank`, `windiest_city_rank` |
| **Marts (Gold)** | `mart_monthly_weather_trends` | `table` | Monthly weighted rollups, `rainy_days_count`, and month-over-month temperature delta (`mom_temp_delta_c`) |
| **Marts (Gold)** | `mart_daily_city_weather`, `mart_monthly_city_weather`, `mart_city_weather_trends` | `table` | Daily/monthly city metrics, 7-day rolling averages, and anomaly vs city baseline (`temp_anomaly_vs_city_avg_c`) |

---

## 3. Data Quality Tests (`dbt build`)

- **Source Freshness (`sources.yml`)**: `silver.stg_weather` monitors `ingested_at` (`warn_after: 36 hours`, `error_after: 72 hours`).
- **Schema Tests (`schema.yml`)**:
  - `unique` and `not_null` on every model surrogate/natural key (`daily_temp_key`, `weather_summary_key`, `location_comparison_key`, `monthly_trend_key`, etc.)
  - `relationships` verifying foreign-key integrity from intermediate & mart models back to `stg_locations` / `stg_cities`
  - `accepted_values` enforcing valid `data_type` (`forecast`, `archive`), `thermal_comfort_band`, and `heat_stress_flag` (`Extreme Heat`, `High Heat`, `Cold Stress`, `Normal`)
- **Singular Business Tests (`dbt_project/tests/`)**: Custom SQL assertions verifying physical bounds (`min_temperature_c <= avg_temperature_c <= max_temperature_c`) and non-negative precipitation invariants.

---

## 4. Running dbt Locally & in Containers

```powershell
# Local virtual environment
.\.venv\Scripts\dbt.exe debug --project-dir dbt_project --profiles-dir dbt_project
.\.venv\Scripts\dbt.exe build --project-dir dbt_project --profiles-dir dbt_project

# Inside Airflow container (isolated /opt/dbt_venv)
docker exec dataflow-airflow-scheduler /opt/dbt_venv/bin/dbt build --project-dir /opt/airflow/project/dbt_project --profiles-dir /opt/airflow/project/dbt_project

# Generate interactive dbt documentation
.\.venv\Scripts\dbt.exe docs generate --project-dir dbt_project --profiles-dir dbt_project
```
