"""Raw Bronze and Silver DataFrame data quality validation and audit persistence."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from database.connection import get_connection
from ingestion.config import CITIES_BY_NAME, HOURLY_VARIABLES
from transformation.config import ETLConfig
from transformation.exceptions import DataValidationError

logger = logging.getLogger(__name__)

QualityStatus = Literal["PASS", "FAIL", "WARN"]
LayerName = Literal["bronze", "silver", "gold"]

__all__ = [
    "DataValidationError",
    "LayerName",
    "QualityStatus",
    "ValidationCheckResult",
    "ValidationReport",
    "record_data_quality_results",
    "validate_raw_records",
    "validate_silver_dataframe",
]


@dataclass(frozen=True)
class ValidationCheckResult:
    """Single data quality check outcome."""

    check_name: str
    table_name: str
    layer: LayerName
    status: QualityStatus
    records_checked: int
    records_failed: int
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class ValidationReport:
    """Aggregated validation report across one or more checks."""

    run_id: str
    layer: LayerName
    checks: list[ValidationCheckResult] = field(default_factory=list)
    checked_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def is_valid(self) -> bool:
        return all(c.status != "FAIL" for c in self.checks)

    @property
    def failed_checks(self) -> list[ValidationCheckResult]:
        return [c for c in self.checks if c.status == "FAIL"]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "layer": self.layer,
            "is_valid": self.is_valid,
            "checked_at": self.checked_at.isoformat(),
            "checks": [
                {
                    "check_name": c.check_name,
                    "table_name": c.table_name,
                    "layer": c.layer,
                    "status": c.status,
                    "records_checked": c.records_checked,
                    "records_failed": c.records_failed,
                    "details": c.details,
                }
                for c in self.checks
            ],
        }


def validate_raw_records(
    raw_records: list[dict[str, Any]],
    run_id: str,
) -> ValidationReport:
    """Validate Bronze raw weather records prior to Silver transformation."""
    checks: list[ValidationCheckResult] = []
    total_records = len(raw_records)

    # 1. Non-empty batch check
    checks.append(
        ValidationCheckResult(
            check_name="bronze_records_present",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if total_records > 0 else "FAIL",
            records_checked=total_records,
            records_failed=0 if total_records > 0 else 1,
            details={"record_count": total_records},
        )
    )

    invalid_structure_ids: list[Any] = []
    length_mismatch_ids: list[Any] = []
    invalid_coord_ids: list[Any] = []
    missing_location_ids: list[Any] = []
    invalid_timestamp_records: list[Any] = []

    for rec in raw_records:
        rec_id = rec.get("id", rec.get("city_name", "unknown"))
        city_name = rec.get("city_name")
        if not isinstance(city_name, str) or not city_name.strip():
            missing_location_ids.append(rec_id)

        lat = rec.get("latitude")
        lon = rec.get("longitude")
        try:
            lat_f = float(lat) if lat is not None else None
            lon_f = float(lon) if lon is not None else None
        except (TypeError, ValueError):
            lat_f, lon_f = None, None
        if (
            lat_f is None
            or lon_f is None
            or not (-90.0 <= lat_f <= 90.0)
            or not (-180.0 <= lon_f <= 180.0)
        ):
            invalid_coord_ids.append(rec_id)

        payload = rec.get("payload")
        if not isinstance(payload, dict):
            invalid_structure_ids.append(rec_id)
            continue

        hourly = payload.get("hourly")
        if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list) or not hourly["time"]:
            invalid_structure_ids.append(rec_id)
            continue

        times = hourly["time"]
        expected_len = len(times)
        bad_ts = False
        for ts in times:
            if not isinstance(ts, str):
                bad_ts = True
                break
            try:
                datetime.fromisoformat(ts.replace("Z", "+00:00"))
            except ValueError:
                bad_ts = True
                break
        if bad_ts:
            invalid_timestamp_records.append(rec_id)

        for var in HOURLY_VARIABLES:
            if var in hourly:
                series = hourly[var]
                if not isinstance(series, list) or len(series) != expected_len:
                    length_mismatch_ids.append(rec_id)
                    break

    checks.append(
        ValidationCheckResult(
            check_name="bronze_location_identifiers_present",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if not missing_location_ids else "FAIL",
            records_checked=total_records,
            records_failed=len(missing_location_ids),
            details={"missing_location_records": missing_location_ids},
        )
    )

    checks.append(
        ValidationCheckResult(
            check_name="bronze_payload_structure_valid",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if not invalid_structure_ids else "FAIL",
            records_checked=total_records,
            records_failed=len(invalid_structure_ids),
            details={"invalid_records": invalid_structure_ids},
        )
    )

    checks.append(
        ValidationCheckResult(
            check_name="bronze_hourly_array_lengths_consistent",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if not length_mismatch_ids else "FAIL",
            records_checked=total_records,
            records_failed=len(length_mismatch_ids),
            details={"mismatched_records": length_mismatch_ids},
        )
    )

    checks.append(
        ValidationCheckResult(
            check_name="bronze_valid_timestamps",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if not invalid_timestamp_records else "FAIL",
            records_checked=total_records,
            records_failed=len(invalid_timestamp_records),
            details={"invalid_timestamp_records": invalid_timestamp_records},
        )
    )

    checks.append(
        ValidationCheckResult(
            check_name="bronze_coordinates_in_bounds",
            table_name="bronze.raw_weather_data",
            layer="bronze",
            status="PASS" if not invalid_coord_ids else "FAIL",
            records_checked=total_records,
            records_failed=len(invalid_coord_ids),
            details={"invalid_coord_records": invalid_coord_ids},
        )
    )

    return ValidationReport(run_id=run_id, layer="bronze", checks=checks)


def validate_silver_dataframe(
    df: pd.DataFrame,
    run_id: str,
    *,
    config: ETLConfig | None = None,
) -> ValidationReport:
    """Run schema, missingness, duplicate, timestamp, location, and domain checks on Silver rows."""
    cfg = config or ETLConfig.from_env()
    checks: list[ValidationCheckResult] = []
    total_rows = len(df)

    # 1. Non-empty dataset
    checks.append(
        ValidationCheckResult(
            check_name="silver_non_empty",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if total_rows > 0 else "FAIL",
            records_checked=total_rows,
            records_failed=0 if total_rows > 0 else 1,
            details={"row_count": total_rows},
        )
    )

    if total_rows == 0:
        return ValidationReport(run_id=run_id, layer="silver", checks=checks)

    # 2. Required key & location columns non-null
    required_cols = ["city_name", "observed_at", "data_type", "run_id", "latitude", "longitude"]
    missing_cols = [c for c in required_cols if c not in df.columns]
    if missing_cols:
        checks.append(
            ValidationCheckResult(
                check_name="silver_required_columns_present",
                table_name="silver.stg_weather",
                layer="silver",
                status="FAIL",
                records_checked=total_rows,
                records_failed=total_rows,
                details={"missing_columns": missing_cols},
            )
        )
        return ValidationReport(run_id=run_id, layer="silver", checks=checks)

    null_key_mask = df[required_cols].isna().any(axis=1)
    null_key_count = int(null_key_mask.sum())
    checks.append(
        ValidationCheckResult(
            check_name="silver_no_null_keys",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if null_key_count == 0 else "FAIL",
            records_checked=total_rows,
            records_failed=null_key_count,
            details={"required_columns": required_cols},
        )
    )

    # 3. Missing values rate check across core meteorological columns
    metric_cols = [
        c
        for c in ("temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh")
        if c in df.columns
    ]
    missing_counts = {c: int(df[c].isna().sum()) for c in metric_cols}
    max_missing_pct = max(
        ((cnt / total_rows) * 100.0 for cnt in missing_counts.values()), default=0.0
    )
    missing_status: QualityStatus
    if any(cnt == total_rows for cnt in missing_counts.values()):
        missing_status = "FAIL"
    elif max_missing_pct > cfg.max_missing_pct_warn:
        missing_status = "WARN"
    else:
        missing_status = "PASS"

    checks.append(
        ValidationCheckResult(
            check_name="silver_missing_values_audit",
            table_name="silver.stg_weather",
            layer="silver",
            status=missing_status,
            records_checked=total_rows,
            records_failed=sum(missing_counts.values()),
            details={
                "missing_counts": missing_counts,
                "max_missing_pct": round(max_missing_pct, 2),
            },
        )
    )

    # 4. Timestamp validity (UTC-aware & within plausible historical/forecast year bounds)
    obs_ts = pd.to_datetime(df["observed_at"], utc=True, errors="coerce")
    bad_ts_mask = obs_ts.isna() | (obs_ts.dt.year < cfg.min_valid_year) | (obs_ts.dt.year > 2105)
    bad_ts_count = int(bad_ts_mask.sum())
    checks.append(
        ValidationCheckResult(
            check_name="silver_valid_timestamps",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if bad_ts_count == 0 else "FAIL",
            records_checked=total_rows,
            records_failed=bad_ts_count,
            details={"min_valid_year": cfg.min_valid_year},
        )
    )

    # 5. No duplicate natural keys
    dup_count = int(df.duplicated(subset=["city_name", "observed_at", "data_type"]).sum())
    checks.append(
        ValidationCheckResult(
            check_name="silver_no_duplicate_keys",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if dup_count == 0 else "FAIL",
            records_checked=total_rows,
            records_failed=dup_count,
            details={"key_columns": ["city_name", "observed_at", "data_type"]},
        )
    )

    # 6. Location identifiers & coordinate bounds
    city_str = df["city_name"].astype("string").str.strip()
    unknown_city_mask = city_str.isna() | (city_str == "") | (~city_str.str.lower().isin(CITIES_BY_NAME.keys()))
    unknown_city_count = int(unknown_city_mask.sum())
    checks.append(
        ValidationCheckResult(
            check_name="silver_known_cities",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if unknown_city_count == 0 else "FAIL",
            records_checked=total_rows,
            records_failed=unknown_city_count,
            details={
                "unknown_cities": sorted(
                    df.loc[unknown_city_mask, "city_name"].astype(str).unique().tolist()
                )
            },
        )
    )

    bad_coord_mask = (
        df["latitude"].isna()
        | df["longitude"].isna()
        | (df["latitude"] < -90.0)
        | (df["latitude"] > 90.0)
        | (df["longitude"] < -180.0)
        | (df["longitude"] > 180.0)
    )
    bad_coord_count = int(bad_coord_mask.sum())
    checks.append(
        ValidationCheckResult(
            check_name="silver_location_coordinates_valid",
            table_name="silver.stg_weather",
            layer="silver",
            status="PASS" if bad_coord_count == 0 else "FAIL",
            records_checked=total_rows,
            records_failed=bad_coord_count,
        )
    )

    # 7. Physical range checks across temperatures, humidity, precip, wind, pressure
    range_rules: list[tuple[str, str, float | None, float | None]] = [
        ("silver_temperature_range", "temperature_c", cfg.temp_min_c, cfg.temp_max_c),
        ("silver_humidity_range", "relative_humidity_pct", cfg.humidity_min_pct, cfg.humidity_max_pct),
        ("silver_precipitation_non_negative", "precipitation_mm", 0.0, None),
        ("silver_rain_non_negative", "rain_mm", 0.0, None),
        ("silver_wind_speed_non_negative", "wind_speed_kmh", 0.0, None),
        (
            "silver_wind_direction_range",
            "wind_direction_deg",
            cfg.wind_direction_min_deg,
            cfg.wind_direction_max_deg,
        ),
        ("silver_surface_pressure_range", "surface_pressure_hpa", cfg.pressure_min_hpa, cfg.pressure_max_hpa),
        ("silver_pressure_msl_range", "pressure_msl_hpa", cfg.pressure_min_hpa, cfg.pressure_max_hpa),
    ]

    for check_name, col, min_val, max_val in range_rules:
        if col not in df.columns:
            continue
        series = df[col]
        non_null = series.notna()
        if int(non_null.sum()) == 0:
            continue
        bad_mask = pd.Series(False, index=df.index)
        if min_val is not None:
            bad_mask = bad_mask | (non_null & (series < min_val))
        if max_val is not None:
            bad_mask = bad_mask | (non_null & (series > max_val))
        failed_count = int(bad_mask.sum())
        checks.append(
            ValidationCheckResult(
                check_name=check_name,
                table_name="silver.stg_weather",
                layer="silver",
                status="PASS" if failed_count == 0 else "FAIL",
                records_checked=int(non_null.sum()),
                records_failed=failed_count,
                details={"column": col, "min": min_val, "max": max_val},
            )
        )

    return ValidationReport(run_id=run_id, layer="silver", checks=checks)


def record_data_quality_results(
    report: ValidationReport,
    engine: Engine | None = None,
) -> int:
    """Persist ValidationReport checks to monitoring.data_quality_results."""
    if not report.checks:
        return 0

    insert_sql = text(
        """
        INSERT INTO monitoring.data_quality_results (
            run_id,
            check_name,
            table_name,
            layer,
            status,
            records_checked,
            records_failed,
            details,
            checked_at
        )
        VALUES (
            :run_id,
            :check_name,
            :table_name,
            :layer,
            :status,
            :records_checked,
            :records_failed,
            CAST(:details AS JSONB),
            :checked_at
        )
        """
    )

    payloads = [
        {
            "run_id": report.run_id,
            "check_name": check.check_name,
            "table_name": check.table_name,
            "layer": check.layer,
            "status": check.status,
            "records_checked": check.records_checked,
            "records_failed": check.records_failed,
            "details": json.dumps(check.details, default=str),
            "checked_at": report.checked_at,
        }
        for check in report.checks
    ]

    with get_connection(engine=engine) as conn:
        conn.execute(insert_sql, payloads)

    logger.info(
        "Recorded %d data quality checks for run_id=%s (layer=%s, valid=%s)",
        len(payloads),
        report.run_id,
        report.layer,
        report.is_valid,
    )
    return len(payloads)
