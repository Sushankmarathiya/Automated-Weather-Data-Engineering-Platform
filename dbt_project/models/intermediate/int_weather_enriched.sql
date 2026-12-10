WITH obs AS (
    SELECT * FROM {{ ref('stg_weather_observations') }}
),

cities AS (
    SELECT * FROM {{ ref('stg_cities') }}
)

SELECT
    obs.weather_observation_key,
    obs.stg_id,
    obs.raw_id,
    obs.run_id,
    cities.city_id,
    cities.city_name,
    cities.state,
    cities.country,
    cities.latitude,
    cities.longitude,
    cities.timezone,
    obs.observed_at,
    obs.observation_date,
    obs.observation_month,
    obs.observation_hour_utc,
    obs.temperature_c,
    obs.relative_humidity_pct,
    obs.precipitation_mm,
    obs.wind_speed_kmh,
    obs.weather_code,
    obs.data_type,
    CASE
        WHEN obs.weather_code = 0 THEN 'Clear Sky'
        WHEN obs.weather_code IN (1, 2, 3) THEN 'Partly Cloudy'
        WHEN obs.weather_code IN (45, 48) THEN 'Fog'
        WHEN obs.weather_code BETWEEN 51 AND 67 THEN 'Rain / Drizzle'
        WHEN obs.weather_code BETWEEN 71 AND 77 THEN 'Snow'
        WHEN obs.weather_code BETWEEN 80 AND 82 THEN 'Rain Showers'
        WHEN obs.weather_code >= 95 THEN 'Thunderstorm'
        ELSE 'Other'
    END AS weather_condition,
    CASE
        WHEN obs.precipitation_mm > 0 THEN 1
        ELSE 0
    END AS is_rainy_hour,
    CASE
        WHEN obs.temperature_c IS NULL THEN 'Unknown'
        WHEN obs.temperature_c < 18.0 THEN 'Cool'
        WHEN obs.temperature_c < 28.0 THEN 'Comfortable'
        WHEN obs.temperature_c < 35.0 THEN 'Warm'
        ELSE 'Hot'
    END AS thermal_comfort_band,
    ROUND(
        AVG(obs.temperature_c) OVER (
            PARTITION BY cities.city_id, obs.data_type
            ORDER BY obs.observed_at
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    )::DOUBLE PRECISION AS rolling_24h_avg_temp_c,
    obs.ingested_at
FROM obs
INNER JOIN cities
    ON obs.city_name = cities.city_name
