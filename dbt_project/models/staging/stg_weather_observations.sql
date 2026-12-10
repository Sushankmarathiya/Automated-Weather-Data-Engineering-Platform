SELECT
    MD5(
        CONCAT_WS(
            '|',
            TRIM(city_name),
            TO_CHAR(observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            LOWER(TRIM(data_type))
        )
    ) AS weather_observation_key,
    stg_id,
    raw_id,
    run_id,
    TRIM(city_name) AS city_name,
    latitude::DOUBLE PRECISION AS latitude,
    longitude::DOUBLE PRECISION AS longitude,
    observed_at,
    (observed_at AT TIME ZONE 'UTC')::DATE AS observation_date,
    DATE_TRUNC('month', observed_at AT TIME ZONE 'UTC')::DATE AS observation_month,
    EXTRACT(HOUR FROM observed_at AT TIME ZONE 'UTC')::INTEGER AS observation_hour_utc,
    temperature_c::DOUBLE PRECISION AS temperature_c,
    relative_humidity_pct::DOUBLE PRECISION AS relative_humidity_pct,
    COALESCE(precipitation_mm, 0.0)::DOUBLE PRECISION AS precipitation_mm,
    wind_speed_kmh::DOUBLE PRECISION AS wind_speed_kmh,
    weather_code::INTEGER AS weather_code,
    LOWER(TRIM(data_type)) AS data_type,
    ingested_at,
    updated_at
FROM {{ source('silver', 'stg_weather') }}
