{{
    config(
        materialized='incremental',
        unique_key='daily_weather_key',
        incremental_strategy='delete+insert',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS ix_int_daily_weather_loc_date ON {{ this }} (location_id, observation_date DESC)"
        ]
    )
}}

WITH hourly AS (
    SELECT *
    FROM {{ ref('int_location_weather') }}
    {% if is_incremental() %}
    WHERE observation_date >= (
        SELECT COALESCE((MAX(observation_date) - INTERVAL '2 days')::DATE, DATE '1940-01-01')
        FROM {{ this }}
    )
    {% endif %}
)

SELECT
    MD5(CONCAT_WS('|', location_id::TEXT, observation_date::TEXT, data_type)) AS daily_weather_key,
    location_id,
    city_name,
    city_slug,
    state,
    country,
    observation_date,
    data_type,
    ROUND(AVG(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
    ROUND(MIN(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
    ROUND(MAX(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
    ROUND((MAX(temperature_c) - MIN(temperature_c))::NUMERIC, 2)::DOUBLE PRECISION AS temp_range_c,
    ROUND(AVG(relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
    ROUND(MIN(relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS min_humidity_pct,
    ROUND(MAX(relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS max_humidity_pct,
    ROUND(SUM(precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
    ROUND(MAX(precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS max_hourly_precipitation_mm,
    SUM(is_rainy_hour)::INTEGER AS rainy_hours_count,
    ROUND(AVG(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
    ROUND(MAX(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
    MODE() WITHIN GROUP (ORDER BY weather_condition) AS dominant_weather_condition,
    COUNT(*)::INTEGER AS observation_count,
    MAX(ingested_at) AS latest_ingested_at
FROM hourly
GROUP BY location_id, city_name, city_slug, state, country, observation_date, data_type
