{{
    config(
        materialized='incremental',
        unique_key='daily_temp_key',
        incremental_strategy='delete+insert',
        post_hook=[
            "CREATE INDEX IF NOT EXISTS ix_mart_daily_temp_loc_date ON {{ this }} (location_id, observation_date DESC)"
        ]
    )
}}

WITH daily_window AS (
    SELECT *
    FROM {{ ref('int_daily_weather') }}
    {% if is_incremental() %}
    -- Look back 9 days so 7-day rolling windows stay exact over the 2-day upsert slice
    WHERE observation_date >= (
        SELECT COALESCE((MAX(observation_date) - INTERVAL '9 days')::DATE, DATE '1940-01-01')
        FROM {{ this }}
    )
    {% endif %}
),

enriched AS (
    SELECT
        daily_weather_key AS daily_temp_key,
        location_id,
        city_name,
        state,
        observation_date,
        data_type,
        avg_temperature_c,
        min_temperature_c,
        max_temperature_c,
        temp_range_c AS diurnal_temp_range_c,
        ROUND(
            AVG(avg_temperature_c) OVER (
                PARTITION BY location_id, data_type
                ORDER BY observation_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            )::NUMERIC,
            2
        )::DOUBLE PRECISION AS temp_7d_moving_avg_c,
        ROUND(
            (
                avg_temperature_c
                - LAG(avg_temperature_c) OVER (
                    PARTITION BY location_id, data_type
                    ORDER BY observation_date
                )
            )::NUMERIC,
            2
        )::DOUBLE PRECISION AS day_over_day_temp_delta_c,
        CASE
            WHEN max_temperature_c >= 40.0 THEN 'Extreme Heat'
            WHEN max_temperature_c >= 35.0 THEN 'High Heat'
            WHEN min_temperature_c <= 5.0 THEN 'Cold Stress'
            ELSE 'Normal'
        END AS heat_stress_flag,
        observation_count
    FROM daily_window
)

SELECT *
FROM enriched
{% if is_incremental() %}
WHERE observation_date >= (
    SELECT COALESCE((MAX(observation_date) - INTERVAL '2 days')::DATE, DATE '1940-01-01')
    FROM {{ this }}
)
{% endif %}
