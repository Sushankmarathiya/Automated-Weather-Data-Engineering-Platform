"""Unit and integration tests for DATAFLOW PostgreSQL schema and connection layer."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError

from database.connection import (
    DEFAULT_SCHEMA_PATH,
    WAREHOUSE_TABLES,
    DatabaseConfig,
    check_connection,
    fetch_table_counts,
    get_connection,
    get_engine,
    get_session,
    initialize_schema,
    reset_engine,
)


# ==============================================================================
# UNIT TESTS
# ==============================================================================


def test_database_config_from_env_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "db.internal")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "weather_dw")
    monkeypatch.setenv("POSTGRES_USER", "etl_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cr3t@pass!")

    cfg = DatabaseConfig.from_env()
    assert cfg.host == "db.internal"
    assert cfg.port == 5433
    assert cfg.database == "weather_dw"
    assert cfg.user == "etl_user"
    assert "s3cr3t" not in cfg.masked_url()
    assert cfg.sqlalchemy_url().drivername == "postgresql+psycopg2"


def test_database_config_missing_env_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        DatabaseConfig.from_env()


def test_database_config_invalid_port_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "not_a_port")
    monkeypatch.setenv("POSTGRES_DB", "dataflow_dw")
    monkeypatch.setenv("POSTGRES_USER", "dataflow_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret")

    with pytest.raises(ValueError, match="POSTGRES_PORT"):
        DatabaseConfig.from_env()


def test_initialize_schema_missing_file_raises(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.sql"
    mock_engine = MagicMock()
    with pytest.raises(FileNotFoundError):
        initialize_schema(schema_path=missing, engine=mock_engine)


def test_check_connection_retries_and_returns_false_on_failure() -> None:
    mock_engine = MagicMock()
    mock_engine.connect.side_effect = OperationalError("SELECT 1", {}, Exception("down"))

    ok = check_connection(engine=mock_engine, max_attempts=3, delay_seconds=0)
    assert ok is False
    assert mock_engine.connect.call_count == 3


def test_schema_sql_contains_expected_objects() -> None:
    sql_text = DEFAULT_SCHEMA_PATH.read_text(encoding="utf-8")
    for schema_name, table_name in WAREHOUSE_TABLES:
        assert f"{schema_name}.{table_name}" in sql_text


# ==============================================================================
# INTEGRATION TESTS (Live PostgreSQL)
# ==============================================================================


@pytest.fixture(scope="module")
def pg_engine():
    """Provide a live PostgreSQL engine and ensure the schema is initialized."""
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not running on configured host/port.")
    initialize_schema(engine=engine)
    yield engine
    reset_engine()


@pytest.mark.integration
def test_postgres_health_check_succeeds(pg_engine) -> None:
    assert check_connection(engine=pg_engine, max_attempts=1) is True


@pytest.mark.integration
def test_initialize_schema_is_idempotent_and_seeds_cities(pg_engine) -> None:
    # Run twice to confirm full idempotency
    initialize_schema(engine=pg_engine)
    initialize_schema(engine=pg_engine)

    with pg_engine.connect() as conn:
        cities = conn.execute(
            text("SELECT city_name FROM gold.dim_city ORDER BY city_name")
        ).scalars().all()

    assert len(cities) == 238
    assert {
        "Bengaluru",
        "Chennai",
        "Delhi",
        "Hyderabad",
        "Kolkata",
        "Mumbai",
        "Jaipur",
        "Leh",
        "Port Blair",
        "Kavaratti",
    }.issubset(set(cities))


@pytest.mark.integration
def test_fetch_table_counts_returns_all_tables(pg_engine) -> None:
    counts = fetch_table_counts(engine=pg_engine)
    expected_keys = {f"{s}.{t}" for s, t in WAREHOUSE_TABLES}
    assert set(counts.keys()) == expected_keys
    assert counts["gold.dim_city"] == 238


@pytest.mark.integration
def test_constraints_and_foreign_keys_enforced(pg_engine) -> None:
    with pytest.raises(IntegrityError):
        with get_connection(engine=pg_engine) as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO bronze.raw_weather_data
                        (run_id, city_name, endpoint_type, request_url, latitude, longitude, payload, payload_hash)
                    VALUES
                        ('test_run', 'Delhi', 'invalid_type', 'https://example.com', 28.6, 77.2, '{}'::jsonb, 'hash1')
                    """
                )
            )

    with pytest.raises(IntegrityError):
        with get_connection(engine=pg_engine) as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO gold.fact_weather
                        (city_id, observed_at, observation_date, data_type, run_id)
                    VALUES
                        (999999, :obs, :obs_date, 'forecast', 'test_run')
                    """
                ),
                {"obs": datetime.now(timezone.utc), "obs_date": date.today()},
            )


@pytest.mark.integration
def test_session_commit_and_rollback(pg_engine) -> None:
    test_run_id = "pytest_phase2_tx_check"

    try:
        # Rollback on exception inside get_session
        with pytest.raises(RuntimeError, match="forced_rollback"):
            with get_session(engine=pg_engine) as session:
                session.execute(
                    text(
                        """
                        INSERT INTO monitoring.pipeline_execution_logs
                            (run_id, task_name, status)
                        VALUES (:run_id, 'tx_rollback_test', 'STARTED')
                        """
                    ),
                    {"run_id": test_run_id},
                )
                raise RuntimeError("forced_rollback")

        with pg_engine.connect() as conn:
            count_after_rollback = conn.execute(
                text(
                    "SELECT COUNT(*) FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"
                ),
                {"run_id": test_run_id},
            ).scalar_one()
        assert count_after_rollback == 0

        # Commit on clean exit
        with get_session(engine=pg_engine) as session:
            session.execute(
                text(
                    """
                    INSERT INTO monitoring.pipeline_execution_logs
                        (run_id, task_name, status)
                    VALUES (:run_id, 'tx_commit_test', 'SUCCESS')
                    """
                ),
                {"run_id": test_run_id},
            )

        with pg_engine.connect() as conn:
            count_after_commit = conn.execute(
                text(
                    "SELECT COUNT(*) FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"
                ),
                {"run_id": test_run_id},
            ).scalar_one()
        assert count_after_commit == 1
    finally:
        with get_connection(engine=pg_engine) as conn:
            conn.execute(
                text(
                    "DELETE FROM monitoring.pipeline_execution_logs WHERE run_id = :run_id"
                ),
                {"run_id": test_run_id},
            )
