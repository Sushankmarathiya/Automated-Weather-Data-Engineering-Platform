"""SRE security, reliability, monitoring, and configuration tests for DATAFLOW."""

from __future__ import annotations

import logging
import signal
import tomllib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dashboard.queries import compute_data_freshness_sla
from database.connection import DatabaseConfig, get_engine, reset_engine
from ingestion.logging_config import JsonLogFormatter, StructuredTextFormatter, redact_sensitive_text
from transformation.pipeline_tasks import task_run_data_quality_checks
from transformation.transform import install_graceful_shutdown_handlers, is_shutdown_requested

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def test_pyproject_toml_valid_pytest_and_ruff_config() -> None:
    pyproject_path = PROJECT_ROOT / "pyproject.toml"
    assert pyproject_path.is_file()
    parsed = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))

    pytest_cfg = parsed["tool"]["pytest"]["ini_options"]
    assert pytest_cfg["testpaths"] == ["tests"]
    assert "--strict-markers" in pytest_cfg["addopts"]
    markers_text = "\n".join(pytest_cfg["markers"])
    for expected_marker in ("integration:", "api:", "dbt:"):
        assert expected_marker in markers_text

    assert parsed["tool"]["ruff"]["target-version"] == "py311"


def test_logging_redacts_secrets_in_json_and_text_formats() -> None:
    secret_msg = (
        "Failed connecting postgresql+psycopg2://dataflow_user:SuperSecret99@db:5432/dw "
        "or calling https://api.open-meteo.com/v1/forecast?apikey=secret_tok_123 "
        "with key AKIA1234567890ABCDEF"
    )
    scrubbed = redact_sensitive_text(secret_msg)
    assert "SuperSecret99" not in scrubbed
    assert "secret_tok_123" not in scrubbed
    assert "AKIA1234567890ABCDEF" not in scrubbed
    assert "://dataflow_user:***@" in scrubbed

    record = logging.LogRecord(
        name="dataflow.security",
        level=logging.ERROR,
        pathname=__file__,
        lineno=10,
        msg=secret_msg,
        args=(),
        exc_info=None,
    )
    record.structured_fields = {
        "password": "my-db-password",
        "webhook_url": "https://hooks.slack.com/services/T00/B00/TOKEN",
        "url": "https://example.org?token=topsecret",
        "city": "Delhi",
    }

    json_line = JsonLogFormatter().format(record)
    text_line = StructuredTextFormatter("%(levelname)s | %(message)s").format(record)

    for line in (json_line, text_line):
        assert "SuperSecret99" not in line
        assert "secret_tok_123" not in line
        assert "AKIA1234567890ABCDEF" not in line
        assert "my-db-password" not in line
        assert "topsecret" not in line
        assert "hooks.slack.com" not in line
        assert "Delhi" in line


def test_database_config_validates_sslmode_and_applies_connect_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DB", "dataflow_dw")
    monkeypatch.setenv("POSTGRES_USER", "dataflow_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test_pw_123")
    monkeypatch.setenv("POSTGRES_SSLMODE", "require")

    cfg = DatabaseConfig.from_env()
    assert cfg.sslmode == "require"
    assert "test_pw_123" not in cfg.masked_url()

    reset_engine()
    engine = get_engine(cfg)
    try:
        assert engine.pool is not None
    finally:
        reset_engine()

    monkeypatch.setenv("POSTGRES_SSLMODE", "broken_mode")
    with pytest.raises(ValueError, match="Invalid POSTGRES_SSLMODE"):
        DatabaseConfig.from_env()


def test_schema_sql_defines_least_privilege_readonly_role() -> None:
    schema_text = (PROJECT_ROOT / "database" / "schema.sql").read_text(encoding="utf-8")
    assert "CREATE ROLE dataflow_readonly NOLOGIN" in schema_text
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA gold TO dataflow_readonly" in schema_text
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO dataflow_readonly" in schema_text
    assert "EXCEPTION WHEN insufficient_privilege" in schema_text


def test_sql_queries_bind_city_inputs_safely() -> None:
    from dashboard.queries import _build_weather_filter_clauses

    malicious_city = "Delhi'; DROP TABLE gold.fact_weather;--"
    empty, where_sql, params = _build_weather_filter_clauses(
        cities=[malicious_city],
        data_type="forecast",
        start_date=None,
        end_date=None,
    )
    assert empty is False
    assert "DROP TABLE" not in where_sql
    assert ":cities" in where_sql
    assert params["cities"] == [malicious_city]


def test_compute_data_freshness_sla_states() -> None:
    now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)

    status_none, lag_none, sla = compute_data_freshness_sla(None, max_lag_hours=24.0, now=now)
    assert status_none == "NO_DATA"
    assert lag_none is None
    assert sla == 24.0

    status_fresh, lag_fresh, _ = compute_data_freshness_sla(
        now - timedelta(hours=3, minutes=30), max_lag_hours=24.0, now=now
    )
    assert status_fresh == "FRESH"
    assert lag_fresh == 3.5

    status_stale, lag_stale, _ = compute_data_freshness_sla(
        now - timedelta(hours=30), max_lag_hours=24.0, now=now
    )
    assert status_stale == "STALE"
    assert lag_stale == 30.0


def test_graceful_shutdown_signal_handler() -> None:
    event = install_graceful_shutdown_handlers()
    assert is_shutdown_requested() is False

    handler = signal.getsignal(signal.SIGINT)
    if callable(handler):
        handler(signal.SIGINT, None)
        assert is_shutdown_requested() is True
    event.clear()
    assert is_shutdown_requested() is False


def test_dq_task_records_data_freshness_sla_check(monkeypatch: pytest.MonkeyPatch) -> None:
    fresh_ts = datetime.now(timezone.utc) - timedelta(hours=2)
    mock_conn = MagicMock()
    mock_conn.execute.side_effect = [
        MagicMock(scalar_one=lambda: 238),
        MagicMock(scalar_one=lambda: 12000),
        MagicMock(scalar_one=lambda: 0),
        MagicMock(scalar_one=lambda: 0),
        MagicMock(scalar_one=lambda: 0),
        MagicMock(scalar_one=lambda: fresh_ts),
    ]
    mock_engine = MagicMock()
    mock_engine.begin.return_value.__enter__.return_value = mock_conn

    recorded_reports = []
    monkeypatch.setattr(
        "transformation.pipeline_tasks.record_data_quality_results",
        lambda report, engine=None: recorded_reports.append(report),
    )
    monkeypatch.setattr("transformation.pipeline_tasks._log_task_event", lambda **kwargs: None)

    result = task_run_data_quality_checks(run_id="sre_freshness_test", engine=mock_engine)
    assert result["is_valid"] is True
    check_names = [c.check_name for c in recorded_reports[0].checks]
    assert "gold_data_freshness_sla" in check_names
    freshness_check = next(
        c for c in recorded_reports[0].checks if c.check_name == "gold_data_freshness_sla"
    )
    assert freshness_check.status == "PASS"


def test_airflow_pipeline_modules_survive_sqlalchemy_14_repository_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Airflow workers (SQLAlchemy 1.4) can run pipeline sync without ORM DeclarativeBase."""
    import builtins

    from transformation.pipeline_tasks import _sync_medallion_to_normalized

    real_import = builtins.__import__

    def _blocking_repo_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "database.repository":
            raise ImportError("Simulated SQLAlchemy 1.4 DeclarativeBase unavailability")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _blocking_repo_import)
    res = _sync_medallion_to_normalized(run_id="airflow_sa14_test", engine=MagicMock())
    assert res == {
        "locations": 0,
        "pipeline_runs": 0,
        "weather_raw": 0,
        "weather_observations": 0,
    }
