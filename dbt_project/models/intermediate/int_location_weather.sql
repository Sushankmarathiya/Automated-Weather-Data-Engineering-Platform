WITH obs AS (
    SELECT * FROM {{ ref('stg_weather_observations') }}
),

locations AS (
    SELECT * FROM {{ ref('stg_locations') }}
)

SELECT
    obs.weather_observation_key,
    obs.stg_id,
    obs.raw_id,
    obs.run_id,
    loc.location_id,
    loc.city_name,
    loc.city_slug,
    loc.state,
    loc.country,
    loc.latitude,
    loc.longitude,
    loc.timezone,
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
        WHEN obs.weather_code = 0 THEN 'Clear sky'
        WHEN obs.weather_code IN (1, 2, 3) THEN 'Partly cloudy'
        WHEN obs.weather_code IN (45, 48) THEN 'Fog'
        WHEN obs.weather_code BETWEEN 51 AND 57 THEN 'Drizzle'
        WHEN obs.weather_code BETWEEN 61 AND 67 THEN 'Rain'
        WHEN obs.weather_code BETWEEN 71 AND 77 THEN 'Snow'
        WHEN obs.weather_code BETWEEN 80 AND 82 THEN 'Rain showers'
        WHEN obs.weather_code BETWEEN 85 AND 86 THEN 'Snow showers'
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
    CASE
        WHEN obs.wind_speed_kmh IS NULL THEN 'Unknown'
        WHEN obs.wind_speed_kmh < 2.0 THEN 'Calm'
        WHEN obs.wind_speed_kmh < 20.0 THEN 'Light Breeze'
        WHEN obs.wind_speed_kmh < 39.0 THEN 'Moderate Breeze'
        WHEN obs.wind_speed_kmh < 62.0 THEN 'Strong Wind'
        ELSE 'Gale+'
    END AS wind_category,
    obs.ingested_at
FROM obs
INNER JOIN locations loc
    ON obs.city_name = loc.city_name
