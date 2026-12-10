SELECT
    MD5(CONCAT_WS('|', city_id::TEXT, observation_date::TEXT, data_type)) AS daily_city_key,
    city_id,
    city_name,
    state,
    observation_date,
    data_type,
    ROUND(AVG(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS avg_temperature_c,
    ROUND(MIN(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS min_temperature_c,
    ROUND(MAX(temperature_c)::NUMERIC, 2)::DOUBLE PRECISION AS max_temperature_c,
    ROUND((MAX(temperature_c) - MIN(temperature_c))::NUMERIC, 2)::DOUBLE PRECISION AS temp_range_c,
    ROUND(AVG(relative_humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS avg_humidity_pct,
    ROUND(SUM(precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS total_precipitation_mm,
    ROUND(MAX(precipitation_mm)::NUMERIC, 2)::DOUBLE PRECISION AS max_hourly_precipitation_mm,
    SUM(is_rainy_hour)::INTEGER AS rainy_hours_count,
    ROUND(AVG(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS avg_wind_speed_kmh,
    ROUND(MAX(wind_speed_kmh)::NUMERIC, 2)::DOUBLE PRECISION AS max_wind_speed_kmh,
    MODE() WITHIN GROUP (ORDER BY weather_condition) AS dominant_weather_condition,
    COUNT(*)::INTEGER AS observation_count
FROM {{ ref('int_weather_enriched') }}
GROUP BY city_id, city_name, state, observation_date, data_type
