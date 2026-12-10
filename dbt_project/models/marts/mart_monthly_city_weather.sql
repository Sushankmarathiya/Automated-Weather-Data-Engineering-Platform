WITH daily AS (
    SELECT * FROM {{ ref('mart_daily_city_weather') }}
)

SELECT
    MD5(
        CONCAT_WS(
            '|',
            city_id::TEXT,
            DATE_TRUNC('month', observation_date)::DATE::TEXT,
            data_type
        )
    ) AS monthly_city_key,
    city_id,
    city_name,
    state,
    DATE_TRUNC('month', observation_date)::DATE AS observation_month,
    data_type,
    ROUND(AVG(avg_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
    ROUND(MIN(min_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
    ROUND(MAX(max_temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
    ROUND(AVG(avg_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
    ROUND(SUM(total_precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
    SUM(CASE WHEN total_precipitation_mm > 0 THEN 1 ELSE 0 END)::INTEGER AS rainy_days_count,
    ROUND(AVG(avg_wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
    ROUND(MAX(max_wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
    SUM(observation_count)::INTEGER AS observation_count
FROM daily
GROUP BY city_id, city_name, state, DATE_TRUNC('month', observation_date)::DATE, data_type
