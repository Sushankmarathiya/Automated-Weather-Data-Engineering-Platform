WITH daily AS (
    SELECT * FROM {{ ref('mart_daily_city_weather') }}
),

city_baselines AS (
    SELECT
        city_id,
        data_type,
        AVG(avg_temperature_c) AS city_baseline_temp_c,
        AVG(avg_humidity_pct) AS city_baseline_humidity_pct
    FROM daily
    GROUP BY city_id, data_type
)

SELECT
    d.daily_city_key AS trend_key,
    d.city_id,
    d.city_name,
    d.state,
    d.observation_date,
    d.data_type,
    d.avg_temperature_c,
    d.min_temperature_c,
    d.max_temperature_c,
    d.avg_humidity_pct,
    d.total_precipitation_mm,
    d.avg_wind_speed_kmh,
    d.dominant_weather_condition,
    ROUND(
        AVG(d.avg_temperature_c) OVER (
            PARTITION BY d.city_id, d.data_type
            ORDER BY d.observation_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    )::DOUBLE PRECISION AS temp_7d_moving_avg_c,
    ROUND(
        SUM(d.total_precipitation_mm) OVER (
            PARTITION BY d.city_id, d.data_type
            ORDER BY d.observation_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    )::DOUBLE PRECISION AS precip_7d_rolling_mm,
    ROUND(
        (
            d.avg_temperature_c
            - LAG(d.avg_temperature_c) OVER (
                PARTITION BY d.city_id, d.data_type
                ORDER BY d.observation_date
            )
        )::NUMERIC,
        2
    )::DOUBLE PRECISION AS temp_delta_vs_prev_day_c,
    ROUND((d.avg_temperature_c - b.city_baseline_temp_c)::NUMERIC, 2)::DOUBLE PRECISION
        AS temp_anomaly_vs_city_avg_c,
    ROUND((d.avg_humidity_pct - b.city_baseline_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION
        AS humidity_anomaly_vs_city_avg_pct
FROM daily d
INNER JOIN city_baselines b
    ON d.city_id = b.city_id
   AND d.data_type = b.data_type
