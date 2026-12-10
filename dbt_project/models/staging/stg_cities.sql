SELECT
    city_id,
    city_name,
    country,
    state,
    latitude,
    longitude,
    timezone,
    is_active,
    created_at,
    updated_at
FROM {{ source('gold', 'dim_city') }}
WHERE is_active = TRUE
