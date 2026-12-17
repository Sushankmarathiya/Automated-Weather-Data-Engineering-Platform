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
    pool_timeout: int = Field(default=30, ge=1, le=300)
    connect_timeout: int = Field(default=10, ge=1, le=120)
    statement_timeout_ms: int = Field(default=60000, ge=0, le=600000)
    sslmode: str = Field(default="prefer")

    @field_validator("host", "database", "user", "password")
    @classmethod
    def _strip_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Database configuration fields must not be empty.")
        return cleaned

    @field_validator("sslmode")
    @classmethod
    def _validate_sslmode(cls, value: str) -> str:
        allowed = {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
        cleaned = value.strip().lower()
        if cleaned not in allowed:
            raise ValueError(
                f"Invalid POSTGRES_SSLMODE {value!r}; expected one of {sorted(allowed)}"
            )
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
            pool_size=int(os.getenv("POSTGRES_POOL_SIZE", "5").strip()),
            max_overflow=int(os.getenv("POSTGRES_MAX_OVERFLOW", "10").strip()),
            pool_recycle=int(os.getenv("POSTGRES_POOL_RECYCLE", "1800").strip()),
            pool_timeout=int(os.getenv("POSTGRES_POOL_TIMEOUT", "30").strip()),
            connect_timeout=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "10").strip()),
            statement_timeout_ms=int(os.getenv("POSTGRES_STATEMENT_TIMEOUT_MS", "60000").strip()),
            sslmode=os.getenv("POSTGRES_SSLMODE", "prefer"),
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
    url_key = (
        f"{url.render_as_string(hide_password=False)}"
        f"|ps={resolved_config.pool_size}|mo={resolved_config.max_overflow}"
        f"|pr={resolved_config.pool_recycle}|pt={resolved_config.pool_timeout}"
        f"|st={resolved_config.statement_timeout_ms}|ssl={resolved_config.sslmode}"
    )

    connect_args: dict[str, Any] = {
        "connect_timeout": resolved_config.connect_timeout,
        "sslmode": resolved_config.sslmode,
    }
    if resolved_config.statement_timeout_ms > 0:
        connect_args["options"] = f"-c statement_timeout={resolved_config.statement_timeout_ms}"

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
                pool_timeout=resolved_config.pool_timeout,
                connect_args=connect_args,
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

        cursor.execute("SELECT to_regclass('public.locations')")
        has_locations_table = cursor.fetchone()[0] is not None
        if has_locations_table:
            loc_upsert_sql = """
                INSERT INTO public.locations (
                    city_name, city_slug, state, country, latitude, longitude, timezone, is_capital
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (city_name) DO UPDATE SET
                    city_slug  = EXCLUDED.city_slug,
                    state      = EXCLUDED.state,
                    country    = EXCLUDED.country,
                    latitude   = EXCLUDED.latitude,
                    longitude  = EXCLUDED.longitude,
                    timezone   = EXCLUDED.timezone,
                    is_capital = EXCLUDED.is_capital,
                    updated_at = NOW()
            """
            loc_rows = [
                (
                    c["city_name"],
                    c["city_name"].strip().lower().replace(" ", "_").replace("(", "").replace(")", ""),
                    c.get("state") or "Unknown",
                    c.get("country", "India"),
                    float(c["latitude"]),
                    float(c["longitude"]),
                    c.get("timezone", "Asia/Kolkata"),
                    bool(c.get("is_capital", False)),
                )
                for c in catalog
            ]
            cursor.executemany(loc_upsert_sql, loc_rows)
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


def run_migrations(
    revision: str = "head",
    alembic_ini_path: Path | str | None = None,
) -> None:
    """Apply versioned Alembic database migrations cleanly using env credentials."""
    from alembic import command
    from alembic.config import Config

    default_ini = Path(__file__).resolve().parent.parent / "alembic.ini"
    ini_file = Path(alembic_ini_path) if alembic_ini_path is not None else default_ini
    if not ini_file.is_file():
        raise FileNotFoundError(f"Alembic configuration file not found: {ini_file}")

    cfg = Config(str(ini_file))
    command.upgrade(cfg, revision)
    logger.info("Alembic migrations applied cleanly up to revision '%s'.", revision)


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
