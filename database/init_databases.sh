#!/bin/sh
set -eu

# Create dedicated Airflow metadata database alongside the DATAFLOW warehouse DB
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE airflow'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
EOSQL

# Initialize DATAFLOW warehouse schemas and tables idempotently
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f /opt/dataflow/schema.sql
