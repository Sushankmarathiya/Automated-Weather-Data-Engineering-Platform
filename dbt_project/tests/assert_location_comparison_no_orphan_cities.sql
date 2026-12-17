-- Singular business test: every location comparison entry has valid ranks & positive counts.
SELECT
    location_comparison_key,
    location_id,
    city_name,
    hottest_city_rank,
    wettest_city_rank,
    windiest_city_rank,
    total_observations
FROM {{ ref('mart_location_comparison') }}
WHERE location_id IS NULL
   OR city_name IS NULL
   OR hottest_city_rank < 1
   OR wettest_city_rank < 1
   OR windiest_city_rank < 1
   OR total_observations <= 0
