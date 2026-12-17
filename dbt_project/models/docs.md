{% docs dataflow_overview %}
DATAFLOW is an end-to-end weather data platform built on PostgreSQL and Apache Airflow.
Raw Open-Meteo API responses flow from Bronze (`bronze.raw_weather_data`) into cleaned Silver staging (`silver.stg_weather`) and normalized relational tables (`public.locations`, `public.weather_observations`), where dbt Core builds analytical intermediate views, incremental tables, and Gold marts.
{% enddocs %}

{% docs weather_metrics_units %}
All meteorological metrics follow SI / Open-Meteo standard units:
- **Temperature (`temperature_c`, `avg_temperature_c`, `min_temperature_c`, `max_temperature_c`)**: Degrees Celsius (°C)
- **Relative Humidity (`relative_humidity_pct`, `avg_humidity_pct`)**: Percentage (0–100%)
- **Precipitation (`precipitation_mm`, `total_precipitation_mm`)**: Millimeters (mm)
- **Wind Speed (`wind_speed_kmh`, `avg_wind_speed_kmh`, `max_wind_speed_kmh`)**: Kilometers per hour (km/h)
{% enddocs %}

{% docs incremental_lookback_strategy %}
Incremental dbt models (`int_daily_weather`, `mart_daily_temperature`, `mart_weather_summary`) use `incremental_strategy = 'delete+insert'` with a 2-day rolling lookback window so late-arriving hourly updates and forecast revisions are reconciled idempotently without rebuilding full multi-year history.
{% enddocs %}
