-- Singular business test: daily temperature ordering (min <= avg <= max) and plausible range.
SELECT
    daily_temp_key,
    city_name,
    observation_date,
    min_temperature_c,
    avg_temperature_c,
    max_temperature_c
FROM {{ ref('mart_daily_temperature') }}
WHERE min_temperature_c > avg_temperature_c
   OR avg_temperature_c > max_temperature_c
   OR min_temperature_c < -90.0
   OR max_temperature_c > 65.0
