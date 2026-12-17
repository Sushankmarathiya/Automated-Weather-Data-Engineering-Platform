-- Singular business test: daily summary precipitation/wind non-negative & humidity within 0..100%.
SELECT
    weather_summary_key,
    city_name,
    observation_date,
    total_precipitation_mm,
    avg_wind_speed_kmh,
    avg_humidity_pct,
    observation_count
FROM {{ ref('mart_weather_summary') }}
WHERE total_precipitation_mm < 0
   OR avg_wind_speed_kmh < 0
   OR max_wind_speed_kmh < 0
   OR avg_humidity_pct < 0
   OR avg_humidity_pct > 100
   OR observation_count <= 0
