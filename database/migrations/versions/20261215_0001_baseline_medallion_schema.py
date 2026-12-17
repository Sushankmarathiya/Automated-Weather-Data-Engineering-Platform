"""Baseline non-destructive verification of existing Medallion schemas & tables.

Revision ID: 20261215_0001
Revises: None
Create Date: 2026-12-15 21:15:00+00:00
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "20261215_0001"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

PROJECT_ROOT = Path(__file__).resolve().parents[3]
SCHEMA_SQL_PATH = PROJECT_ROOT / "database" / "schema.sql"
CATALOG_JSON_PATH = PROJECT_ROOT / "ingestion" / "cities_catalog.json"


def upgrade() -> None:
    """Ensure Medallion schemas (bronze, silver, gold, monitoring) exist without losing data."""
    if not SCHEMA_SQL_PATH.is_file():
        raise FileNotFoundError(f"Expected baseline schema SQL not found: {SCHEMA_SQL_PATH}")

    sql_text = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    op.execute(sql_text)

    if CATALOG_JSON_PATH.is_file() and not op.get_context().as_sql:
        cities = json.loads(CATALOG_JSON_PATH.read_text(encoding="utf-8"))
        if cities:
            bind = op.get_bind()
            bind.execute(
                sa.text(
                    """
                    INSERT INTO gold.dim_city (city_name, country, state, latitude, longitude, timezone)
                    VALUES (:city_name, :country, :state, :latitude, :longitude, :timezone)
                    ON CONFLICT (city_name) DO UPDATE SET
                        country    = EXCLUDED.country,
                        state      = EXCLUDED.state,
                        latitude   = EXCLUDED.latitude,
                        longitude  = EXCLUDED.longitude,
                        timezone   = EXCLUDED.timezone,
                        updated_at = NOW()
                    """
                ),
                [
                    {
                        "city_name": c["city_name"],
                        "country": c.get("country", "India"),
                        "state": c.get("state"),
                        "latitude": float(c["latitude"]),
                        "longitude": float(c["longitude"]),
                        "timezone": c.get("timezone", "Asia/Kolkata"),
                    }
                    for c in cities
                ],
            )


def downgrade() -> None:
    """Intentionally preserves baseline Medallion tables and historical warehouse data."""
    pass
