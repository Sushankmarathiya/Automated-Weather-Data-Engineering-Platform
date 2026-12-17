{{ config(materialized='table') }}

WITH aggregated AS (
    SELECT
        MD5(CONCAT_WS('|', d.location_id::TEXT, d.data_type)) AS location_comparison_key,
        d.location_id,
        d.city_name,
        d.city_slug,
        d.state,
        d.country,
        l.latitude,
        l.longitude,
        d.data_type,
        ROUND(
            (SUM(d.avg_temperature_c * d.observation_count) / NULLIF(SUM(d.observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_temperature_c,
        ROUND(MAX(d.max_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
        ROUND(MIN(d.min_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
        ROUND(
            (SUM(d.avg_humidity_pct * d.observation_count) / NULLIF(SUM(d.observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_humidity_pct,
        ROUND(SUM(d.total_precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
        ROUND(
            (SUM(d.avg_wind_speed_kmh * d.observation_count) / NULLIF(SUM(d.observation_count), 0))::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_wind_speed_kmh,
        ROUND(MAX(d.max_wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
        COUNT(DISTINCT d.observation_date)::INTEGER AS days_observed,
        SUM(d.observation_count)::INTEGER AS total_observations
    FROM {{ ref('int_daily_weather') }} d
    INNER JOIN {{ ref('stg_locations') }} l
        ON d.location_id = l.location_id
    GROUP BY
        d.location_id,
        d.city_name,
        d.city_slug,
        d.state,
        d.country,
        l.latitude,
        l.longitude,
        d.data_type
)

SELECT
    location_comparison_key,
    location_id,
    city_name,
    city_slug,
    state,
    country,
    latitude,
    longitude,
    data_type,
    avg_temperature_c,
    max_temperature_c,
    min_temperature_c,
    avg_humidity_pct,
    total_precipitation_mm,
    avg_wind_speed_kmh,
    max_wind_speed_kmh,
    days_observed,
    total_observations,
    RANK() OVER (
        PARTITION BY data_type
        ORDER BY avg_temperature_c DESC NULLS LAST, city_name ASC
    )::INTEGER AS hottest_city_rank,
    RANK() OVER (
        PARTITION BY data_type
        ORDER BY total_precipitation_mm DESC NULLS LAST, city_name ASC
    )::INTEGER AS wettest_city_rank,
    RANK() OVER (
        PARTITION BY data_type
        ORDER BY avg_wind_speed_kmh DESC NULLS LAST, city_name ASC
    )::INTEGER AS windiest_city_rank
FROM aggregated
