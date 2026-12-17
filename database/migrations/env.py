"""Alembic migration environment loading PostgreSQL URL securely from .env / env vars."""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from database.connection import DatabaseConfig
from database.models import Base

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata

_MANAGED_SCHEMAS = {"public"}


def include_object(object_, name, type_, reflected, compare_to):  # type: ignore[no-untyped-def]
    """Restrict autogenerate diffing to Alembic-managed normalized relational tables."""
    if type_ == "table":
        schema = getattr(object_, "schema", None) or "public"
        return schema in _MANAGED_SCHEMAS and name in {
            "locations",
            "pipeline_runs",
            "weather_raw",
            "weather_observations",
            "ingestion_logs",
        }
    return True


def _resolved_url() -> str:
    cfg = DatabaseConfig.from_env()
    return cfg.sqlalchemy_url().render_as_string(hide_password=False)


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode generating pure SQL without DB connections."""
    context.configure(
        url=_resolved_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        include_schemas=True,
        include_object=include_object,
        compare_type=True,
        compare_server_default=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode with connection pooling & transaction safety."""
    section = config.get_section(config.config_ini_section, {})
    section["sqlalchemy.url"] = _resolved_url()

    connectable = engine_from_config(
        section,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        future=True,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_schemas=True,
            include_object=include_object,
            compare_type=True,
            compare_server_default=True,
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
