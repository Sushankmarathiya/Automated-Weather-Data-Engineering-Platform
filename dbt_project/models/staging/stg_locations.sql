SELECT
    city_id AS location_id,
    city_name,
    REPLACE(REPLACE(REPLACE(LOWER(TRIM(city_name)), ' ', '_'), '(', ''), ')', '') AS city_slug,
    COALESCE(state, 'Unknown') AS state,
    country,
    latitude::DOUBLE PRECISION AS latitude,
    longitude::DOUBLE PRECISION AS longitude,
    timezone,
    is_active,
    created_at,
    updated_at
FROM {{ source('gold', 'dim_city') }}
