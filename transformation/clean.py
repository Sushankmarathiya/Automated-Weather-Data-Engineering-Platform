"""Silver layer cleaning, timestamp standardization, deduplication, and city normalization."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from ingestion.api_client import CITIES_BY_NAME

logger = logging.getLogger(__name__)

SILVER_COLUMNS: tuple[str, ...] = (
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

NUMERIC_RANGE_BOUNDS: dict[str, tuple[float | None, float | None]] = {
    "temperature_c": (-90.0, 65.0),
    "relative_humidity_pct": (0.0, 100.0),
    "precipitation_mm": (0.0, None),
    "wind_speed_kmh": (0.0, None),
}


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
    winds = _series_or_none("wind_speed_10m")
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
                "wind_speed_kmh": winds[idx],
                "weather_code": codes[idx],
                "data_type": data_type,
                "ingested_at": ingested_at,
            }
        )
    return rows


def _normalize_city_metadata(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize city names and coordinates against the canonical city catalog."""
    cleaned = df.copy()
    cleaned["city_name"] = cleaned["city_name"].astype("string").str.strip()
    cleaned = cleaned[cleaned["city_name"].notna() & (cleaned["city_name"] != "")]

    def _map_city(row: pd.Series) -> tuple[str, float | None, float | None]:
        raw_name = str(row["city_name"]).strip()
        city_obj = CITIES_BY_NAME.get(raw_name.lower())
        if city_obj is not None:
            return city_obj.city_name, city_obj.latitude, city_obj.longitude
        return raw_name.title(), row["latitude"], row["longitude"]

    mapped = cleaned.apply(_map_city, axis=1, result_type="expand")
    if not mapped.empty:
        cleaned["city_name"] = mapped[0]
        cleaned["latitude"] = pd.to_numeric(mapped[1], errors="coerce")
        cleaned["longitude"] = pd.to_numeric(mapped[2], errors="coerce")

    cleaned["data_type"] = cleaned["data_type"].astype("string").str.strip().str.lower()
    return cleaned


def _standardize_types_and_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    """Enforce UTC timestamps and strict numeric dtypes."""
    typed = df.copy()
    typed["observed_at"] = pd.to_datetime(typed["observed_at"], utc=True, errors="coerce")
    typed["ingested_at"] = pd.to_datetime(typed["ingested_at"], utc=True, errors="coerce")
    typed["ingested_at"] = typed["ingested_at"].fillna(pd.Timestamp.now(tz="UTC"))

    typed = typed.dropna(subset=["observed_at", "city_name", "data_type"]).copy()

    for col in ("latitude", "longitude", "temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh"):
        typed[col] = pd.to_numeric(typed[col], errors="coerce").astype("float64")

    raw_id_num = pd.to_numeric(typed["raw_id"], errors="coerce")
    typed["raw_id"] = raw_id_num.astype("Int64")

    code_num = pd.to_numeric(typed["weather_code"], errors="coerce")
    code_num = code_num.where(code_num.isna() | (code_num >= 0), np.nan)
    typed["weather_code"] = code_num.round().astype("Int64")

    return typed


def _handle_out_of_range_and_missing(df: pd.DataFrame) -> pd.DataFrame:
    """Nullify physically invalid sensor readings and impute short hourly gaps."""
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

    # Interpolate short gaps (up to 2 consecutive hours) within each city/type series
    group_keys = ["city_name", "data_type"]
    for col in ("temperature_c", "relative_humidity_pct", "wind_speed_kmh"):
        cleaned[col] = (
            cleaned.groupby(group_keys, sort=False)[col]
            .transform(lambda s: s.interpolate(method="linear", limit=2, limit_area="inside"))
            .round(2)
        )

    cleaned["precipitation_mm"] = cleaned["precipitation_mm"].round(2)
    cleaned["weather_code"] = (
        cleaned.groupby(group_keys, sort=False)["weather_code"]
        .transform(lambda s: s.ffill(limit=1))
        .astype("Int64")
    )

    return cleaned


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
) -> pd.DataFrame:
    """Transform raw Bronze weather records into a cleaned, deduplicated Silver DataFrame."""
    if not raw_records:
        logger.warning("No Bronze records provided to clean_bronze_records.")
        return _empty_silver_dataframe()

    flattened_rows: list[dict[str, Any]] = []
    for record in raw_records:
        flattened_rows.extend(_flatten_bronze_record(record, override_run_id=run_id))

    if not flattened_rows:
        logger.warning("Bronze records contained zero hourly observations.")
        return _empty_silver_dataframe()

    df = pd.DataFrame(flattened_rows)
    initial_count = len(df)

    df = _normalize_city_metadata(df)
    df = _standardize_types_and_timestamps(df)
    df = _handle_out_of_range_and_missing(df)
    df = _deduplicate_silver(df)

    df = df[list(SILVER_COLUMNS)]
    logger.info(
        "Cleaned Silver dataset: %d raw hourly rows -> %d clean deduplicated rows.",
        initial_count,
        len(df),
    )
    return df
