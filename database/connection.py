"""PostgreSQL connection, session management, health checks, and schema initialization."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Connection, Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

logger = logging.getLogger(__name__)
load_dotenv(override=False)

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"
DEFAULT_CITY_CATALOG_PATH = (
    Path(__file__).resolve().parent.parent / "ingestion" / "cities_catalog.json"
)

WAREHOUSE_TABLES: tuple[tuple[str, str], ...] = (
    ("bronze", "raw_weather_data"),
    ("silver", "stg_weather"),
    ("gold", "dim_city"),
    ("gold", "fact_weather"),
    ("gold", "daily_weather_summary"),
    ("monitoring", "pipeline_execution_logs"),
    ("monitoring", "data_quality_results"),
)

_engine_lock = threading.Lock()
_cached_engine: Engine | None = None
_cached_url_key: str | None = None


class DatabaseConfig(BaseModel):
    """Environment-driven PostgreSQL connection configuration."""

    host: str = Field(..., min_length=1)
    port: int = Field(default=5432, ge=1, le=65535)
    database: str = Field(..., min_length=1)
    user: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)
    pool_size: int = Field(default=5, ge=1, le=50)
    max_overflow: int = Field(default=10, ge=0, le=100)
    pool_recycle: int = Field(default=1800, ge=60)
    connect_timeout: int = Field(default=10, ge=1, le=120)

    @field_validator("host", "database", "user", "password")
    @classmethod
    def _strip_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Database configuration fields must not be empty.")
        return cleaned

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> DatabaseConfig:
        """Load database credentials from environment variables or an optional .env file."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=True)

        missing = [
            key
            for key in ("POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")
            if not os.getenv(key, "").strip()
        ]
        if missing:
            raise ValueError(
                f"Missing required PostgreSQL environment variables: {', '.join(missing)}"
            )

        raw_port = os.getenv("POSTGRES_PORT", "5432").strip()
        try:
            port = int(raw_port)
        except ValueError as exc:
            raise ValueError(f"Invalid POSTGRES_PORT value: {raw_port!r}") from exc

        return cls(
            host=os.environ["POSTGRES_HOST"],
            port=port,
            database=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
        )

    def sqlalchemy_url(self) -> URL:
        """Build a SQLAlchemy URL object with properly escaped credentials."""
        return URL.create(
            drivername="postgresql+psycopg2",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        )

    def masked_url(self) -> str:
        """Return a log-safe connection string with the password redacted."""
        return self.sqlalchemy_url().render_as_string(hide_password=True)


def get_engine(config: DatabaseConfig | None = None) -> Engine:
    """Return a cached SQLAlchemy Engine configured for PostgreSQL."""
    global _cached_engine, _cached_url_key

    resolved_config = config or DatabaseConfig.from_env()
    url = resolved_config.sqlalchemy_url()
    url_key = url.render_as_string(hide_password=False)

    with _engine_lock:
        if _cached_engine is None or _cached_url_key != url_key:
            if _cached_engine is not None:
                _cached_engine.dispose()
            logger.info("Creating SQLAlchemy engine for %s", resolved_config.masked_url())
            _cached_engine = create_engine(
                url,
                pool_pre_ping=True,
                pool_size=resolved_config.pool_size,
                max_overflow=resolved_config.max_overflow,
                pool_recycle=resolved_config.pool_recycle,
                connect_args={"connect_timeout": resolved_config.connect_timeout},
                future=True,
            )
            _cached_url_key = url_key
        return _cached_engine


def reset_engine() -> None:
    """Dispose and clear the cached SQLAlchemy engine."""
    global _cached_engine, _cached_url_key
    with _engine_lock:
        if _cached_engine is not None:
            _cached_engine.dispose()
            _cached_engine = None
            _cached_url_key = None


@contextmanager
def get_connection(engine: Engine | None = None) -> Iterator[Connection]:
    """Provide a transactional SQLAlchemy Core connection."""
    target_engine = engine or get_engine()
    with target_engine.begin() as connection:
        yield connection


@contextmanager
def get_session(engine: Engine | None = None) -> Iterator[Session]:
    """Provide a transactional SQLAlchemy ORM session with automatic commit/rollback."""
    target_engine = engine or get_engine()
    session_factory = sessionmaker(bind=target_engine, expire_on_commit=False, future=True)
    session = session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def check_connection(
    engine: Engine | None = None,
    max_attempts: int = 3,
    delay_seconds: float = 1.0,
) -> bool:
    """Verify PostgreSQL connectivity using a lightweight SELECT 1 probe with retries."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")

    target_engine = engine or get_engine()
    for attempt in range(1, max_attempts + 1):
        try:
            with target_engine.connect() as conn:
                result = conn.execute(text("SELECT 1")).scalar_one()
                if result == 1:
                    logger.info("PostgreSQL health check succeeded on attempt %d.", attempt)
                    return True
        except SQLAlchemyError as exc:
            logger.warning(
                "PostgreSQL health check failed (attempt %d/%d): %s",
                attempt,
                max_attempts,
                exc,
            )
            if attempt < max_attempts and delay_seconds > 0:
                time.sleep(delay_seconds)
    return False


def _seed_city_catalog(raw_conn: Any) -> int:
    """Upsert all cities from the centralized catalog JSON into gold.dim_city."""
    if not DEFAULT_CITY_CATALOG_PATH.is_file():
        return 0
    catalog = json.loads(DEFAULT_CITY_CATALOG_PATH.read_text(encoding="utf-8"))
    if not catalog:
        return 0

    upsert_sql = """
        INSERT INTO gold.dim_city (city_name, country, state, latitude, longitude, timezone)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (city_name) DO UPDATE SET
            country    = EXCLUDED.country,
            state      = EXCLUDED.state,
            latitude   = EXCLUDED.latitude,
            longitude  = EXCLUDED.longitude,
            timezone   = EXCLUDED.timezone,
            updated_at = NOW()
    """
    rows = [
        (
            c["city_name"],
            c.get("country", "India"),
            c.get("state"),
            float(c["latitude"]),
            float(c["longitude"]),
            c.get("timezone", "Asia/Kolkata"),
        )
        for c in catalog
    ]
    with raw_conn.cursor() as cursor:
        cursor.executemany(upsert_sql, rows)
    return len(rows)


def initialize_schema(
    schema_path: Path | str | None = None,
    engine: Engine | None = None,
) -> None:
    """Execute the warehouse DDL script idempotently against PostgreSQL."""
    sql_file = Path(schema_path) if schema_path is not None else DEFAULT_SCHEMA_PATH
    if not sql_file.is_file():
        raise FileNotFoundError(f"Schema SQL file not found: {sql_file}")

    sql_script = sql_file.read_text(encoding="utf-8")
    if not sql_script.strip():
        raise ValueError(f"Schema SQL file is empty: {sql_file}")

    target_engine = engine or get_engine()
    raw_conn = target_engine.raw_connection()
    try:
        with raw_conn.cursor() as cursor:
            cursor.execute(sql_script)
        seeded = _seed_city_catalog(raw_conn)
        raw_conn.commit()
        logger.info(
            "Database schema initialized successfully from %s (%d catalog cities synced)",
            sql_file,
            seeded,
        )
    except Exception:
        raw_conn.rollback()
        logger.exception("Failed to initialize database schema from %s", sql_file)
        raise
    finally:
        raw_conn.close()


def fetch_table_counts(engine: Engine | None = None) -> dict[str, int]:
    """Return row counts for all core DATAFLOW warehouse tables."""
    target_engine = engine or get_engine()
    counts: dict[str, int] = {}
    with target_engine.connect() as conn:
        for schema_name, table_name in WAREHOUSE_TABLES:
            qualified = f"{schema_name}.{table_name}"
            row_count = conn.execute(text(f"SELECT COUNT(*) FROM {qualified}")).scalar_one()
            counts[qualified] = int(row_count)
    return counts
