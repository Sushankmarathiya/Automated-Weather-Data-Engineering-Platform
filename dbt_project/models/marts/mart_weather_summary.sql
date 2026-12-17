{{
    config(
        materialized='incremental',
        unique_key='weather_summary_key',
        incremental_strategy='delete+insert',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS ix_mart_weather_summary_loc_date ON {{ this }} (location_id, observation_date DESC)"
        ]
    )
}}

SELECT
    daily_weather_key AS weather_summary_key,
    location_id,
    city_name,
    city_slug,
    state,
    country,
    observation_date,
    data_type,
    avg_temperature_c,
    max_temperature_c,
    min_temperature_c,
    temp_range_c,
    avg_humidity_pct,
    total_precipitation_mm,
    max_hourly_precipitation_mm,
    rainy_hours_count,
    avg_wind_speed_kmh,
    max_wind_speed_kmh,
    dominant_weather_condition,
    observation_count,
    latest_ingested_at
FROM {{ ref('int_daily_weather') }}
{% if is_incremental() %}
WHERE observation_date >= (
    SELECT COALESCE((MAX(observation_date) - INTERVAL '2 days')::DATE, DATE '1940-01-01')
    FROM {{ this }}
)
{% endif %}
