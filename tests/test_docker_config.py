"""Static and configuration validation tests for DATAFLOW Docker infrastructure."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DOCKERFILE_PATH = PROJECT_ROOT / "Dockerfile"
COMPOSE_PATH = PROJECT_ROOT / "docker-compose.yml"
DOCKERIGNORE_PATH = PROJECT_ROOT / ".dockerignore"
ENV_EXAMPLE_PATH = PROJECT_ROOT / ".env.example"
REQUIREMENTS_PATH = PROJECT_ROOT / "requirements.txt"


def _load_compose() -> dict:
    return yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))


def test_docker_compose_required_services_networks_and_volumes() -> None:
    compose = _load_compose()

    services = compose.get("services", {})
    expected_services = {
        "postgres",
        "airflow-metadata-db",
        "airflow-init",
        "airflow-webserver",
        "airflow-scheduler",
        "dataflow-app",
        "streamlit",
    }
    assert expected_services.issubset(services.keys())

    networks = compose.get("networks", {})
    assert {"dataflow-backend", "dataflow-frontend"}.issubset(networks.keys())

    volumes = compose.get("volumes", {})
    assert {"postgres_data", "airflow_db_data"}.issubset(volumes.keys())


def test_docker_compose_healthchecks_restart_policies_and_dependencies() -> None:
    compose = _load_compose()
    services = compose["services"]

    long_running = [
        "postgres",
        "airflow-metadata-db",
        "airflow-webserver",
        "airflow-scheduler",
        "dataflow-app",
        "streamlit",
    ]
    for name in long_running:
        svc = services[name]
        assert "healthcheck" in svc, f"{name} missing healthcheck"
        assert svc.get("restart") == "unless-stopped", f"{name} restart policy mismatch"
        assert "dataflow-backend" in svc.get("networks", []), f"{name} missing backend network"

    assert services["airflow-init"].get("restart") == "no"
    assert set(services["airflow-init"]["depends_on"].keys()) >= {
        "postgres",
        "airflow-metadata-db",
    }
    assert services["airflow-webserver"]["depends_on"]["airflow-init"]["condition"] == (
        "service_completed_successfully"
    )
    assert services["airflow-scheduler"]["depends_on"]["airflow-init"]["condition"] == (
        "service_completed_successfully"
    )
    assert services["streamlit"]["depends_on"]["dataflow-app"]["condition"] == (
        "service_healthy"
    )
    assert "ports" not in services["airflow-metadata-db"]

    for name in ("postgres", "airflow-webserver", "streamlit"):
        for port_mapping in services[name].get("ports", []):
            assert str(port_mapping).startswith("127.0.0.1:"), (
                f"{name} port {port_mapping} should bind only to localhost"
            )


def test_dataflow_app_command_python_syntax_is_valid() -> None:
    compose = _load_compose()
    shell_script = compose["services"]["dataflow-app"]["command"][2]
    match = re.search(r"exec python -c '\n(.*?)\n'\s*$", shell_script, re.DOTALL)
    assert match is not None, "Could not locate embedded Python loop in dataflow-app command"
    ast.parse(match.group(1))


def test_no_hardcoded_secrets_in_docker_files() -> None:
    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    dockerfile_text = DOCKERFILE_PATH.read_text(encoding="utf-8")

    forbidden_literals = [
        "FERNET_KEY=46",
        "SuperSecret",
        "AKIA",
        "password=postgres",
        "PASSWORD=postgres",
        "PASSWORD=airflow",
    ]
    for text in (compose_text, dockerfile_text):
        for literal in forbidden_literals:
            assert literal not in text

    compose = _load_compose()
    airflow_env = compose["services"]["airflow-webserver"]["environment"]
    assert "${AIRFLOW_DB_USER:-airflow}" in airflow_env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    assert "@airflow-metadata-db:5432/" in airflow_env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]


def test_dockerfile_multistage_non_root_and_constraints() -> None:
    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")

    assert "AS builder" in dockerfile
    assert "AS app" in dockerfile
    assert "AS airflow" in dockerfile
    assert "USER dataflow" in dockerfile
    assert "USER airflow" in dockerfile
    assert "HEALTHCHECK " in dockerfile
    assert "constraints-2.10.5/constraints-3.11.txt" in dockerfile
    assert "dbt-core~=1.11.17" in dockerfile


def test_dockerignore_env_example_and_pinned_requirements() -> None:
    dockerignore = DOCKERIGNORE_PATH.read_text(encoding="utf-8")
    for required_pattern in (".env", ".env.*", "!.env.example", ".git/", ".venv/", "data/bronze/*", "!dbt_project/**/*.md"):
        assert required_pattern in dockerignore

    env_example = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    for required_var in ("AIRFLOW_DB_NAME=", "AIRFLOW_DB_USER=", "AIRFLOW_DB_PASSWORD="):
        assert required_var in env_example

    req_lines = [
        line.strip()
        for line in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert req_lines
    for line in req_lines:
        assert "~=" in line, f"Expected pinned ~= specifier in requirements.txt: {line}"
