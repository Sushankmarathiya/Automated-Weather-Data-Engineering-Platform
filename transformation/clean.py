"""Silver layer cleaning, UTC standardization, deduplication, and derived weather metrics."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from ingestion.config import CITIES_BY_NAME
from ingestion.validators import WMO_WEATHER_CODES
from transformation.config import ETLConfig
from transformation.exceptions import TransformationError

logger = logging.getLogger(__name__)

# Exact 13 columns persisted to legacy silver.stg_weather PostgreSQL table
SILVER_PG_COLUMNS: tuple[str, ...] = (
    "raw_id",
    "run_id",
    "city_name",
    "latitude",
    "longitude",
    "observed_at",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
    "data_type",
    "ingested_at",
)

# Full standardized Silver schema including extended Open-Meteo metrics & derived features
SILVER_COLUMNS: tuple[str, ...] = (
    *SILVER_PG_COLUMNS,
    "rain_mm",
    "wind_direction_deg",
    "surface_pressure_hpa",
    "pressure_msl_hpa",
    "weather_condition",
    "apparent_temperature_c",
    "thermal_comfort_band",
    "is_rainy_hour",
    "wind_beaufort_category",
)

NUMERIC_RANGE_BOUNDS: dict[str, tuple[float | None, float | None]] = {
    "temperature_c": (-90.0, 65.0),
    "relative_humidity_pct": (0.0, 100.0),
    "precipitation_mm": (0.0, None),
    "rain_mm": (0.0, None),
    "wind_speed_kmh": (0.0, None),
    "wind_direction_deg": (0.0, 360.0),
    "surface_pressure_hpa": (300.0, 1100.0),
    "pressure_msl_hpa": (300.0, 1100.0),
}

_CANONICAL_NAME_MAP: dict[str, str] = {k: v.city_name for k, v in CITIES_BY_NAME.items()}
_CANONICAL_LAT_MAP: dict[str, float] = {k: v.latitude for k, v in CITIES_BY_NAME.items()}
_CANONICAL_LON_MAP: dict[str, float] = {k: v.longitude for k, v in CITIES_BY_NAME.items()}


def _empty_silver_dataframe() -> pd.DataFrame:
    """Return an empty DataFrame matching the Silver schema."""
    return pd.DataFrame(columns=list(SILVER_COLUMNS))


def _flatten_bronze_record(
    record: dict[str, Any],
    override_run_id: str | None = None,
) -> list[dict[str, Any]]:
    """Flatten one Bronze weather payload into hourly observation dictionaries."""
    payload = record.get("payload") or {}
    hourly = payload.get("hourly") or {}
    timestamps = hourly.get("time") or []
    if not timestamps:
        return []

    n_rows = len(timestamps)
    raw_id = record.get("id")
    run_id = override_run_id or record.get("run_id") or "unknown"
    city_name = record.get("city_name")
    latitude = record.get("latitude", payload.get("latitude"))
    longitude = record.get("longitude", payload.get("longitude"))
    data_type = record.get("endpoint_type") or record.get("data_type") or "forecast"
    ingested_at = record.get("extracted_at") or datetime.now(timezone.utc)

    def _series_or_none(key: str) -> list[Any]:
        values = hourly.get(key)
        if isinstance(values, list) and len(values) == n_rows:
            return values
        return [None] * n_rows

    temps = _series_or_none("temperature_2m")
    hums = _series_or_none("relative_humidity_2m")
    precips = _series_or_none("precipitation")
    rain = _series_or_none("rain")
    winds = _series_or_none("wind_speed_10m")
    wind_dirs = _series_or_none("wind_direction_10m")
    sfc_pressures = _series_or_none("surface_pressure")
    msl_pressures = _series_or_none("pressure_msl")
    codes = _series_or_none("weather_code")

    rows: list[dict[str, Any]] = []
    for idx in range(n_rows):
        rows.append(
            {
                "raw_id": raw_id,
                "run_id": run_id,
                "city_name": city_name,
                "latitude": latitude,
                "longitude": longitude,
                "observed_at": timestamps[idx],
                "temperature_c": temps[idx],
                "relative_humidity_pct": hums[idx],
                "precipitation_mm": precips[idx],
                "rain_mm": rain[idx],
                "wind_speed_kmh": winds[idx],
                "wind_direction_deg": wind_dirs[idx],
                "surface_pressure_hpa": sfc_pressures[idx],
                "pressure_msl_hpa": msl_pressures[idx],
                "weather_code": codes[idx],
                "data_type": data_type,
                "ingested_at": ingested_at,
            }
        )
    return rows


def _normalize_city_metadata(df: pd.DataFrame) -> pd.DataFrame:
    """Vectorized normalization of city names and coordinates against canonical catalog."""
    cleaned = df.copy()
    stripped = cleaned["city_name"].astype("string").str.strip()
    valid_mask = stripped.notna() & (stripped != "")
    cleaned = cleaned.loc[valid_mask].copy()
    if cleaned.empty:
        return cleaned

    lookup_keys = stripped.loc[valid_mask].str.lower()
    mapped_names = lookup_keys.map(_CANONICAL_NAME_MAP)
    fallback_names = stripped.loc[valid_mask].str.title()

    cleaned["city_name"] = mapped_names.fillna(fallback_names).astype(object)
    cleaned["latitude"] = pd.to_numeric(
        lookup_keys.map(_CANONICAL_LAT_MAP).fillna(cleaned["latitude"]), errors="coerce"
    )
    cleaned["longitude"] = pd.to_numeric(
        lookup_keys.map(_CANONICAL_LON_MAP).fillna(cleaned["longitude"]), errors="coerce"
    )
    cleaned["data_type"] = (
        cleaned["data_type"].astype("string").str.strip().str.lower().astype(object)
    )
    return cleaned


def _standardize_types_and_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce UTC timestamps and strict numeric dtypes."""
    typed = df.copy()
    typed["observed_at"] = pd.to_datetime(typed["observed_at"], utc=True, errors="coerce")
    typed["ingested_at"] = pd.to_datetime(typed["ingested_at"], utc=True, errors="coerce")
    typed["ingested_at"] = typed["ingested_at"].fillna(pd.Timestamp.now(tz="UTC"))

    typed = typed.dropna(subset=["observed_at", "city_name", "data_type"]).copy()

    numeric_cols = (
        "latitude",
        "longitude",
        "temperature_c",
        "relative_humidity_pct",
        "precipitation_mm",
        "rain_mm",
        "wind_speed_kmh",
        "wind_direction_deg",
        "surface_pressure_hpa",
        "pressure_msl_hpa",
    )
    for col in numeric_cols:
        typed[col] = pd.to_numeric(typed[col], errors="coerce").astype("float64")

    raw_id_num = pd.to_numeric(typed["raw_id"], errors="coerce")
    typed["raw_id"] = raw_id_num.astype("Int64")

    code_num = pd.to_numeric(typed["weather_code"], errors="coerce")
    code_num = code_num.where(code_num.isna() | (code_num >= 0), np.nan)
    typed["weather_code"] = code_num.round().astype("Int64")

    return typed


def _handle_out_of_range_and_missing(
    df: pd.DataFrame,
    *,
    max_gap_hours: int = 2,
) -> pd.DataFrame:
    """Nullify invalid sensor readings and impute only contiguous hourly gaps."""
    if df.empty:
        return df

    cleaned = df.sort_values(["city_name", "data_type", "observed_at"]).copy()

    for col, (min_val, max_val) in NUMERIC_RANGE_BOUNDS.items():
        if min_val is not None:
            cleaned.loc[cleaned[col] < min_val, col] = np.nan
        if max_val is not None:
            cleaned.loc[cleaned[col] > max_val, col] = np.nan

    # Dry intervals occasionally arrive as null precipitation; default to 0.0 mm
    cleaned["precipitation_mm"] = cleaned["precipitation_mm"].fillna(0.0)

    # Identify contiguous (<= 1 hour step) segments per city/data_type so multi-hour gaps are never bridged
    same_series = (cleaned["city_name"] == cleaned["city_name"].shift(1)) & (
        cleaned["data_type"] == cleaned["data_type"].shift(1)
    )
    within_hour_step = same_series & (cleaned["observed_at"].diff() <= pd.Timedelta(hours=1))
    contiguous_segment = (~within_hour_step).cumsum()

    if max_gap_hours > 0:
        for col in (
            "temperature_c",
            "relative_humidity_pct",
            "wind_speed_kmh",
            "surface_pressure_hpa",
            "pressure_msl_hpa",
        ):
            cleaned[col] = (
                cleaned.groupby(contiguous_segment, sort=False)[col]
                .transform(
                    lambda s: s.interpolate(
                        method="linear", limit=max_gap_hours, limit_area="inside"
                    )
                )
                .round(2)
            )
    else:
        for col in (
            "temperature_c",
            "relative_humidity_pct",
            "wind_speed_kmh",
            "surface_pressure_hpa",
            "pressure_msl_hpa",
        ):
            cleaned[col] = cleaned[col].round(2)

    cleaned["precipitation_mm"] = cleaned["precipitation_mm"].round(2)
    cleaned["rain_mm"] = cleaned["rain_mm"].round(2)
    cleaned["wind_direction_deg"] = cleaned["wind_direction_deg"].round(1)
    cleaned["weather_code"] = (
        cleaned.groupby(contiguous_segment, sort=False)["weather_code"]
        .transform(lambda s: s.ffill(limit=1))
        .astype("Int64")
    )

    return cleaned


def _add_derived_weather_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Compute human-readable condition labels, apparent temp, comfort bands, and flags."""
    if df.empty:
        return df.reindex(columns=list(SILVER_COLUMNS))

    enriched = df.copy()

    # 1. Human-readable WMO weather condition
    def _map_wmo(val: Any) -> str:
        if val is None or pd.isna(val):
            return "Unknown"
        code_int = int(val)
        return WMO_WEATHER_CODES.get(code_int, f"Unknown ({code_int})")

    enriched["weather_condition"] = enriched["weather_code"].map(_map_wmo)

    # 2. Apparent temperature (°C) using Steadman vapor-pressure + wind formula
    temp = enriched["temperature_c"]
    hum = enriched["relative_humidity_pct"]
    wind_ms = enriched["wind_speed_kmh"] / 3.6
    valid_at = temp.notna() & hum.notna() & wind_ms.notna()
    vapor_pressure = (hum / 100.0) * 6.105 * np.exp((17.27 * temp) / (237.7 + temp))
    apparent_series = np.where(
        valid_at,
        temp + 0.33 * vapor_pressure - 0.70 * wind_ms - 4.00,
        np.nan,
    )
    enriched["apparent_temperature_c"] = pd.Series(
        apparent_series, index=enriched.index, dtype="float64"
    ).round(2)

    # 3. Thermal comfort band
    enriched["thermal_comfort_band"] = np.select(
        [
            temp.isna(),
            temp < 18.0,
            temp < 28.0,
            temp < 35.0,
        ],
        ["Unknown", "Cool", "Comfortable", "Warm"],
        default="Hot",
    )

    # 4. Rainy hour indicator (0/1)
    rainy_mask = (enriched["precipitation_mm"].fillna(0.0) > 0.0) | (
        enriched["rain_mm"].fillna(0.0) > 0.0
    )
    enriched["is_rainy_hour"] = rainy_mask.astype("int64")

    # 5. Wind speed category (km/h Beaufort groupings)
    ws = enriched["wind_speed_kmh"]
    enriched["wind_beaufort_category"] = np.select(
        [
            ws.isna(),
            ws < 2.0,
            ws < 20.0,
            ws < 39.0,
            ws < 62.0,
        ],
        ["Unknown", "Calm", "Light Breeze", "Moderate Breeze", "Strong Wind"],
        default="Gale+",
    )

    return enriched


def _deduplicate_silver(df: pd.DataFrame) -> pd.DataFrame:
    """Remove duplicate (city_name, observed_at, data_type) keeping the newest record."""
    if df.empty:
        return df

    ordered = df.sort_values(
        ["city_name", "observed_at", "data_type", "ingested_at", "raw_id"],
        na_position="first",
    )
    deduped = ordered.drop_duplicates(
        subset=["city_name", "observed_at", "data_type"],
        keep="last",
    )
    return deduped.reset_index(drop=True)


def clean_bronze_records(
    raw_records: list[dict[str, Any]],
    run_id: str | None = None,
    *,
    config: ETLConfig | None = None,
) -> pd.DataFrame:
    """Transform raw Bronze weather records into a cleaned, enriched, deduplicated Silver DataFrame."""
    if not raw_records:
        logger.warning("No Bronze records provided to clean_bronze_records.")
        return _empty_silver_dataframe()

    cfg = config or ETLConfig.from_env()

    try:
        flattened_rows: list[dict[str, Any]] = []
        for record in raw_records:
            flattened_rows.extend(_flatten_bronze_record(record, override_run_id=run_id))

        if not flattened_rows:
            logger.warning("Bronze records contained zero hourly observations.")
            return _empty_silver_dataframe()

        df = pd.DataFrame(flattened_rows)
        initial_count = len(df)

        df = _normalize_city_metadata(df)
        if df.empty:
            logger.warning("All flattened rows were dropped due to missing location identifiers.")
            return _empty_silver_dataframe()

        df = _standardize_types_and_timestamps(df)
        if df.empty:
            logger.warning("All rows were dropped due to invalid timestamps or required keys.")
            return _empty_silver_dataframe()

        df = _handle_out_of_range_and_missing(
            df, max_gap_hours=cfg.interpolation_max_gap_hours
        )
        df = _deduplicate_silver(df)
        df = _add_derived_weather_metrics(df)

        df = df[list(SILVER_COLUMNS)]
        logger.info(
            "Cleaned Silver dataset: %d raw hourly rows -> %d clean deduplicated rows.",
            initial_count,
            len(df),
        )
        return df
    except Exception as exc:
        raise TransformationError(f"Failed transforming Bronze records into Silver: {exc}") from exc


transform_weather_records = clean_bronze_records
