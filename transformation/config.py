"""Centralized ETL configuration for Silver transformation, quality checks, and loading."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv
from pydantic import BaseModel, Field

load_dotenv(override=False)


class ETLConfig(BaseModel):
    """Environment-driven settings controlling transformation, validation, and loading."""

    silver_dir: Path = Field(default=Path("data/silver"))
    db_batch_size: int = Field(default=2000, ge=100, le=50000)
    interpolation_max_gap_hours: int = Field(default=2, ge=0, le=12)
    temp_min_c: float = Field(default=-90.0)
    temp_max_c: float = Field(default=65.0)
    humidity_min_pct: float = Field(default=0.0)
    humidity_max_pct: float = Field(default=100.0)
    pressure_min_hpa: float = Field(default=300.0)
    pressure_max_hpa: float = Field(default=1100.0)
    wind_direction_min_deg: float = Field(default=0.0)
    wind_direction_max_deg: float = Field(default=360.0)
    min_valid_year: int = Field(default=1940, ge=1900, le=2025)
    max_missing_pct_warn: float = Field(default=25.0, ge=0.0, le=100.0)
    sync_normalized_schema: bool = Field(default=True)

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> ETLConfig:
        """Load ETL parameters from environment variables or an optional .env file."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=True)

        sync_raw = os.getenv("ETL_SYNC_NORMALIZED_SCHEMA", "true").strip().lower()
        return cls(
            silver_dir=Path(os.getenv("DATA_SILVER_DIR", "data/silver").strip() or "data/silver"),
            db_batch_size=int(os.getenv("ETL_DB_BATCH_SIZE", "2000").strip()),
            interpolation_max_gap_hours=int(
                os.getenv("ETL_INTERPOLATION_MAX_GAP_HOURS", "2").strip()
            ),
            temp_min_c=float(os.getenv("ETL_TEMP_MIN_C", "-90.0").strip()),
            temp_max_c=float(os.getenv("ETL_TEMP_MAX_C", "65.0").strip()),
            humidity_min_pct=float(os.getenv("ETL_HUMIDITY_MIN_PCT", "0.0").strip()),
            humidity_max_pct=float(os.getenv("ETL_HUMIDITY_MAX_PCT", "100.0").strip()),
            pressure_min_hpa=float(os.getenv("ETL_PRESSURE_MIN_HPA", "300.0").strip()),
            pressure_max_hpa=float(os.getenv("ETL_PRESSURE_MAX_HPA", "1100.0").strip()),
            min_valid_year=int(os.getenv("ETL_MIN_VALID_YEAR", "1940").strip()),
            max_missing_pct_warn=float(os.getenv("ETL_MAX_MISSING_PCT_WARN", "25.0").strip()),
            sync_normalized_schema=sync_raw in {"1", "true", "yes", "on"},
        )
