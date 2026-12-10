-- Singular test: daily minimum temperature must never exceed daily maximum temperature.
SELECT
    daily_city_key,
    city_name,
    observation_date,
    min_temperature_c,
    max_temperature_c
FROM {{ ref('mart_daily_city_weather') }}
WHERE min_temperature_c > max_temperature_c
