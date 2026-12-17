"""Unit and integration tests for SQLAlchemy ORM, repository UPSERTs, and Alembic migrations."""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError

from database import (
    Base,
    DatabaseConfig,
    Location,
    PipelineRun,
    WeatherObservation,
    WeatherRaw,
    WeatherWarehouseRepository,
    check_connection,
    get_connection,
    get_engine,
    get_session,
    initialize_schema,
    reset_engine,
    run_migrations,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ALEMBIC_INI_PATH = PROJECT_ROOT / "alembic.ini"


# ==============================================================================
# UNIT TESTS (Pooling Config, ORM Constraints, Indexes, Alembic Scripts, UPSERT SQL)
# ==============================================================================


def test_database_config_reads_pool_and_statement_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_DB", "dataflow_dw")
    monkeypatch.setenv("POSTGRES_USER", "dataflow_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test_pw")
    monkeypatch.setenv("POSTGRES_POOL_SIZE", "12")
    monkeypatch.setenv("POSTGRES_MAX_OVERFLOW", "24")
    monkeypatch.setenv("POSTGRES_POOL_RECYCLE", "900")
    monkeypatch.setenv("POSTGRES_POOL_TIMEOUT", "45")
    monkeypatch.setenv("POSTGRES_STATEMENT_TIMEOUT_MS", "30000")

    cfg = DatabaseConfig.from_env()
    assert cfg.pool_size == 12
    assert cfg.max_overflow == 24
    assert cfg.pool_recycle == 900
    assert cfg.pool_timeout == 45
    assert cfg.statement_timeout_ms == 30000


def test_normalized_orm_metadata_keys_constraints_and_indexes() -> None:
    expected_tables = {
        "public.locations",
        "public.pipeline_runs",
        "public.weather_raw",
        "public.weather_observations",
        "public.ingestion_logs",
    }
    assert expected_tables.issubset(set(Base.metadata.tables.keys()))

    obs_table = Base.metadata.tables["public.weather_observations"]
    uq_names = {c.name for c in obs_table.constraints}
    assert "uq_weather_obs_loc_time_type" in uq_names
    fk_targets = {fk.column.table.name for fk in obs_table.foreign_keys}
    assert {"locations", "weather_raw", "pipeline_runs"}.issubset(fk_targets)
    index_names = {idx.name for idx in obs_table.indexes}
    assert {
        "ix_weather_obs_loc_date_type",
        "ix_weather_obs_observed_at",
        "ix_weather_obs_run_id",
        "ix_weather_obs_date_code",
    }.issubset(index_names)


def test_repository_deduplicates_observation_batch_before_upsert() -> None:
    ts1 = datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc)
    ts2 = datetime(2026, 12, 15, 1, 0, tzinfo=timezone.utc)
    rows = [
        {
            "location_id": 1,
            "run_id": "run_old",
            "observed_at": ts1,
            "data_type": "forecast",
            "temperature_c": 18.0,
        },
        {
            "location_id": 1,
            "run_id": "run_new",
            "observed_at": ts1,
            "data_type": "forecast",
            "temperature_c": 19.5,
        },
        {
            "location_id": 1,
            "run_id": "run_new",
            "observed_at": ts2,
            "data_type": "forecast",
            "temperature_c": 17.2,
        },
    ]

    deduped = WeatherWarehouseRepository.deduplicate_observation_batch(rows)
    assert len(deduped) == 2
    by_ts = {r["observed_at"]: r for r in deduped}
    assert by_ts[ts1]["temperature_c"] == 19.5
    assert by_ts[ts1]["run_id"] == "run_new"
    assert by_ts[ts1]["observation_date"] == date(2026, 12, 15)


def test_alembic_script_history_is_linear_and_valid() -> None:
    assert ALEMBIC_INI_PATH.is_file()
    cfg = Config(str(ALEMBIC_INI_PATH))
    script_dir = ScriptDirectory.from_config(cfg)
    heads = script_dir.get_heads()
    assert heads == ["20261215_0002"]
    revisions = [rev.revision for rev in script_dir.walk_revisions()]
    assert revisions == ["20261215_0002", "20261215_0001"]


def test_parameterized_analytics_query_compiles_with_bind_params() -> None:
    repo = WeatherWarehouseRepository()
    stmt = (
        Location.__table__.join(
            WeatherObservation.__table__,
            Location.location_id == WeatherObservation.location_id,
        )
    )
    assert stmt is not None
    compiled = (
        WeatherObservation.__table__.select()
        .where(WeatherObservation.observation_date >= date(2026, 12, 1))
        .compile(dialect=postgresql.dialect())
    )
    assert "observation_date_1" in str(compiled)
    assert compiled.params["observation_date_1"] == date(2026, 12, 1)
    assert "2026-12-01" not in str(compiled)


# ==============================================================================
# INTEGRATION TESTS (Alembic Upgrade, Preservation, UPSERTs, Transactions)
# ==============================================================================


@pytest.fixture(scope="module")
def migrated_pg_engine():
    reset_engine()
    engine = get_engine()
    if not check_connection(engine=engine, max_attempts=2, delay_seconds=0.5):
        pytest.skip("PostgreSQL service is not reachable.")
    initialize_schema(engine=engine)
    run_migrations(revision="head", alembic_ini_path=ALEMBIC_INI_PATH)
    yield engine
    reset_engine()


@pytest.mark.integration
def test_alembic_upgrade_preserves_data_and_creates_normalized_tables(migrated_pg_engine) -> None:
    inspector = inspect(migrated_pg_engine)
    public_tables = set(inspector.get_table_names(schema="public"))
    assert {
        "alembic_version",
        "locations",
        "pipeline_runs",
        "weather_raw",
        "weather_observations",
        "ingestion_logs",
    }.issubset(public_tables)

    with migrated_pg_engine.connect() as conn:
        dim_city_cnt = conn.execute(text("SELECT COUNT(*) FROM gold.dim_city")).scalar_one()
        loc_cnt = conn.execute(text("SELECT COUNT(*) FROM public.locations")).scalar_one()
        alembic_rev = conn.execute(text("SELECT version_num FROM public.alembic_version")).scalar_one()

    assert dim_city_cnt >= 238
    assert loc_cnt >= dim_city_cnt
    assert alembic_rev == "20261215_0002"


@pytest.mark.integration
def test_repository_upserts_handle_duplicates_and_constraints(migrated_pg_engine) -> None:
    repo = WeatherWarehouseRepository(engine=migrated_pg_engine)
    test_run_id = f"pytest_norm_db_{uuid.uuid4().hex[:8]}"
    obs_time = datetime(2098, 6, 15, 12, 0, tzinfo=timezone.utc)

    try:
        loc_map = repo.upsert_locations(
            [
                {
                    "city_name": "Delhi",
                    "state": "Delhi (NCT)",
                    "country": "India",
                    "latitude": 28.6519,
                    "longitude": 77.2315,
                    "timezone": "Asia/Kolkata",
                    "is_capital": True,
                }
            ]
        )
        delhi_id = loc_map["Delhi"]

        run_pk = repo.upsert_pipeline_run(
            run_id=test_run_id,
            status="RUNNING",
            trigger_source="pytest",
        )
        raw_id1, ins1 = repo.upsert_weather_raw(
            location_id=delhi_id,
            pipeline_run_pk=run_pk,
            run_id=test_run_id,
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast",
            payload={"hourly": {"time": ["2098-06-15T12:00"]}},
            payload_hash=f"hash_{test_run_id}",
            record_count=1,
        )
        raw_id2, ins2 = repo.upsert_weather_raw(
            location_id=delhi_id,
            pipeline_run_pk=run_pk,
            run_id=test_run_id,
            endpoint_type="forecast",
            request_url="https://api.open-meteo.com/v1/forecast",
            payload={"hourly": {"time": ["2098-06-15T12:00"]}},
            payload_hash=f"hash_{test_run_id}",
            record_count=1,
        )
        assert ins1 is True
        assert ins2 is False
        assert raw_id1 == raw_id2

        # Duplicate batch within same UPSERT updates smoothly without constraint error
        upserted = repo.bulk_upsert_weather_observations(
            [
                {
                    "location_id": delhi_id,
                    "raw_id": raw_id1,
                    "pipeline_run_pk": run_pk,
                    "run_id": test_run_id,
                    "observed_at": obs_time,
                    "data_type": "forecast",
                    "temperature_c": 34.0,
                    "relative_humidity_pct": 40.0,
                    "precipitation_mm": 0.0,
                    "rain_mm": 0.0,
                    "wind_speed_kmh": 11.2,
                    "wind_direction_deg": 270.0,
                    "surface_pressure_hpa": 985.0,
                    "pressure_msl_hpa": 1005.2,
                    "weather_code": 0,
                    "weather_condition": "Clear sky",
                    "ingested_at": datetime.now(timezone.utc),
                },
                {
                    "location_id": delhi_id,
                    "raw_id": raw_id1,
                    "pipeline_run_pk": run_pk,
                    "run_id": test_run_id,
                    "observed_at": obs_time,
                    "data_type": "forecast",
                    "temperature_c": 35.2,
                    "relative_humidity_pct": 38.0,
                    "precipitation_mm": 0.0,
                    "rain_mm": 0.0,
                    "wind_speed_kmh": 12.0,
                    "wind_direction_deg": 275.0,
                    "surface_pressure_hpa": 985.1,
                    "pressure_msl_hpa": 1005.3,
                    "weather_code": 1,
                    "weather_condition": "Mainly clear",
                    "ingested_at": datetime.now(timezone.utc),
                },
            ]
        )
        assert upserted == 1

        analytics = repo.fetch_daily_location_analytics(
            city_names=["Delhi"],
            start_date=date(2098, 6, 15),
            end_date=date(2098, 6, 15),
            data_type="forecast",
        )
        assert len(analytics) == 1
        assert analytics[0]["avg_temp_c"] == 35.2

        # Foreign key violation enforcement check
        with pytest.raises(IntegrityError):
            with get_session(engine=migrated_pg_engine) as sess:
                sess.add(
                    WeatherRaw(
                        location_id=999999,
                        run_id=test_run_id,
                        endpoint_type="forecast",
                        request_url="https://example.com",
                        payload={},
                        payload_hash="bad_fk_hash",
                    )
                )
    finally:
        with get_connection(engine=migrated_pg_engine) as conn:
            conn.execute(
                text("DELETE FROM public.ingestion_logs WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM public.weather_observations WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM public.weather_raw WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
            conn.execute(
                text("DELETE FROM public.pipeline_runs WHERE run_id = :run_id"),
                {"run_id": test_run_id},
            )
