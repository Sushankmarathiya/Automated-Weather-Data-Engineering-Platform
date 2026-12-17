# ==============================================================================
# DATAFLOW — Multi-Stage, Optimized, Non-Root Dockerfile
# ==============================================================================
# Targets:
#   * builder : Compiles & installs Python dependencies into /opt/venv
#   * app     : Minimal non-root Python 3.13 runtime for Streamlit & DataFlow CLI
#   * airflow : Official Apache Airflow 2.10.5 (Python 3.11) + isolated /opt/dbt_venv
# ==============================================================================

FROM python:3.13-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade "pip<27.0,>=24.0" && \
    pip install --no-cache-dir -r requirements.txt

# ------------------------------------------------------------------------------
# Minimal Non-Root Application & Streamlit Dashboard Image
# ------------------------------------------------------------------------------
FROM python:3.13-slim AS app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:${PATH}" \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/venv /opt/venv

# Create non-root runtime user sharing root group (GID 0) for bind-mount parity
RUN useradd --uid 10001 --gid 0 --create-home --shell /bin/bash dataflow && \
    mkdir -p /app/data/bronze /app/data/silver /app/data/lake /app/logs && \
    chown -R 10001:0 /app && \
    chmod -R g+rwX /app

COPY --chown=10001:0 .streamlit/ ./.streamlit/
COPY --chown=10001:0 alembic.ini .
COPY --chown=10001:0 database/ ./database/
COPY --chown=10001:0 ingestion/ ./ingestion/
COPY --chown=10001:0 transformation/ ./transformation/
COPY --chown=10001:0 dbt_project/ ./dbt_project/
COPY --chown=10001:0 dashboard/ ./dashboard/
COPY --chown=10001:0 tests/ ./tests/

USER dataflow

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=3 \
    CMD ["curl", "--fail", "http://localhost:8501/_stcore/health"]

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]

# ==============================================================================
# Airflow Target (SQLAlchemy < 2.0 isolated from dbt-core via /opt/dbt_venv)
# ==============================================================================
FROM apache/airflow:2.10.5-python3.11 AS airflow

USER root

RUN python -m venv /opt/dbt_venv && \
    /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade "pip<27.0,>=24.0" && \
    /opt/dbt_venv/bin/pip install --no-cache-dir \
        "dbt-core~=1.11.17" \
        "dbt-postgres~=1.11.0"

RUN mkdir -p /opt/airflow/project/data/bronze \
             /opt/airflow/project/data/silver \
             /opt/airflow/project/data/lake \
             /opt/airflow/project/logs && \
    chown -R airflow:root /opt/airflow/project

USER airflow

# Pin via Apache Airflow's official 2.10.5 constraints file to preserve
# SQLAlchemy 1.4 compatibility while exposing ETL/S3/Alembic dependencies.
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt" \
    pandas \
    numpy \
    requests \
    tenacity \
    python-dotenv \
    pydantic \
    psycopg2-binary \
    alembic \
    pyarrow \
    boto3 \
    botocore

ENV PYTHONPATH=/opt/airflow/project \
    DBT_EXECUTABLE=/opt/dbt_venv/bin/dbt
