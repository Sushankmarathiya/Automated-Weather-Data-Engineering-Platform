{{ config(materialized='table') }}

WITH monthly_agg AS (
    SELECT
        location_id,
        city_name,
        city_slug,
        state,
        country,
        DATE_TRUNC('month', observation_date)::DATE AS observation_month,
        data_type,
        ROUND(
            (SUM(avg_temperature_c * observation_count) / NULLIF(SUM(observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_temperature_c,
        ROUND(MAX(max_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
        ROUND(MIN(min_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
        ROUND(
            (SUM(avg_humidity_pct * observation_count) / NULLIF(SUM(observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_humidity_pct,
        ROUND(SUM(total_precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
        SUM(CASE WHEN total_precipitation_mm > 0 THEN 1 ELSE 0 END)::INTEGER AS rainy_days_count,
        ROUND(
            (SUM(avg_wind_speed_kmh * observation_count) / NULLIF(SUM(observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_wind_speed_kmh,
        ROUND(MAX(max_wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
        SUM(observation_count)::INTEGER AS observation_count
    FROM {{ ref('int_daily_weather') }}
    GROUP BY
        location_id,
        city_name,
        city_slug,
        state,
        country,
        DATE_TRUNC('month', observation_date)::DATE,
        data_type
)

SELECT
    MD5(CONCAT_WS('|', location_id::TEXT, observation_month::TEXT, data_type)) AS monthly_trend_key,
    location_id,
    city_name,
    city_slug,
    state,
    country,
    observation_month,
    data_type,
    avg_temperature_c,
    max_temperature_c,
    min_temperature_c,
    avg_humidity_pct,
    total_precipitation_mm,
    rainy_days_count,
    avg_wind_speed_kmh,
    max_wind_speed_kmh,
    observation_count,
    ROUND(
        (
            avg_temperature_c
            - LAG(avg_temperature_c) OVER (
                PARTITION BY location_id, data_type
                ORDER BY observation_month
            )
        )::NUMERIC,
        2
    )::DOUBLE PRECISION AS mom_temp_delta_c
FROM monthly_agg
