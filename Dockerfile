# ==============================================================================
# DATAFLOW — Multi-Target Dockerfile
# ==============================================================================
# Targets:
#   * app     : Python 3.11 runtime for Streamlit dashboard, ETL, dbt & tests
#   * airflow : Apache Airflow 2.10.5 (Python 3.11) with isolated /opt/dbt_venv
# ==============================================================================

FROM python:3.11-slim AS app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY database/ ./database/
COPY ingestion/ ./ingestion/
COPY transformation/ ./transformation/
COPY dbt_project/ ./dbt_project/
COPY dashboard/ ./dashboard/
COPY data/ ./data/
COPY logs/ ./logs/
COPY tests/ ./tests/

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]

# ==============================================================================
# Airflow Target (SQLAlchemy < 2.0 isolated from dbt-core via /opt/dbt_venv)
# ==============================================================================

FROM apache/airflow:2.10.5-python3.11 AS airflow

USER root

RUN python -m venv /opt/dbt_venv && \
    /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip && \
    /opt/dbt_venv/bin/pip install --no-cache-dir \
        "dbt-core>=1.10.0,<1.12.0" \
        "dbt-postgres>=1.10.0,<1.12.0"

RUN mkdir -p /opt/airflow/project/data/bronze \
             /opt/airflow/project/data/silver \
             /opt/airflow/project/logs && \
    chown -R airflow:root /opt/airflow/project

USER airflow

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt" \
    pandas \
    numpy \
    requests \
    tenacity \
    python-dotenv \
    pydantic \
    psycopg2-binary \
    pyarrow

ENV PYTHONPATH=/opt/airflow/project \
    DBT_EXECUTABLE=/opt/dbt_venv/bin/dbt
