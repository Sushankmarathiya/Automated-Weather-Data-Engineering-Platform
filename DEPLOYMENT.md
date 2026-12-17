# DATAFLOW — Deployment Strategy & Cloud Evaluation

This guide evaluates realistic deployment options for **Streamlit**, **PostgreSQL 16**, **Apache Airflow**, and **AWS S3** based directly on DATAFLOW's architecture ([`Dockerfile`](Dockerfile), [`docker-compose.yml`](docker-compose.yml), and [`AWS_SETUP.md`](AWS_SETUP.md)).

---

## 1. Component-by-Component Cloud & Free-Tier Evaluation

Not every service in a production data engineering stack can—or should—run on free-tier infrastructure.

| Component | Free / Hobby Options & Limitations | Recommended Production Deployment | Sizing & Connectivity Notes |
| :--- | :--- | :--- | :--- |
| **Streamlit Dashboard** (`dashboard/app.py`) | **Streamlit Community Cloud** (free) or **Render / Railway Hobby**: viable **only** if PostgreSQL is reachable publicly over TLS (`POSTGRES_SSLMODE=require`), and hobby containers cold-sleep when inactive. | **AWS ECS Fargate / App Runner**, **DigitalOcean App Platform**, or **VM behind HTTPS reverse proxy (Caddy/Nginx)** | `0.5–1 vCPU`, `512 MiB–1 GiB` RAM; keep in the same private VPC/network as PostgreSQL for sub-millisecond query latency. |
| **PostgreSQL Warehouse** (`postgres`) | **Neon / Supabase / Aiven Free Tier**: good for prototyping small city subsets (e.g., 6 metro cities), but free storage (`500 MB`) and compute sleep quotas are quickly stressed by hourly ingestion across all 238 cities + dbt marts. | **Amazon RDS for PostgreSQL 16**, **Cloud SQL**, or **Docker VM + persistent EBS volume + automated `pg_dump` backups** | Enable `POSTGRES_SSLMODE=require`, automated snapshots, and `dataflow_readonly` grants for dashboard/BI reads. |
| **Apache Airflow** (`webserver`, `scheduler`, `airflow-metadata-db`) | **Not viable on free-tier PaaS instances.** Continuous Airflow Webserver + Scheduler + LocalExecutor workers require steady background RAM (`~1.5–2.5 GiB` even before dbt runs). | **Dedicated Cloud VM** (`AWS EC2 t3.medium`, `DigitalOcean 4 GiB`, `Hetzner CPX21`) running Docker Compose, **AWS MWAA**, or **Astronomer Astro** | Allocate `>= 2 vCPU / 4 GiB RAM` when co-locating Airflow, Metadata DB, Postgres, and Streamlit on one host. |
| **AWS S3 Data Lake** (`raw`, `processed`, `analytics`) | AWS Free Tier (first 12 months: `5 GB` S3 Standard) or **LocalStack (`--profile aws-local`)** for zero-cost local development. | **Amazon S3 (`ap-south-1`)** with Bucket Versioning, Public Access Block, AES-256 encryption, Lifecycle Glacier tiering, and **IAM Roles** | See [`AWS_SETUP.md`](AWS_SETUP.md) for bucket hardening and least-privilege IAM JSON policies. |

---

## 2. Deployment Architecture A — Single-VM Docker Compose (Cost-Effective Full Stack)

Ideal for startups, portfolio live demos, and self-hosted cloud servers (`Ubuntu 24.04 LTS`, `2+ vCPU`, `4+ GiB RAM`, Docker Engine + Compose v2).

### Steps
1. **Provision VM & Firewall**
   - Allow inbound `22` (SSH restricted to your IP), `80`, and `443` (Caddy / Nginx HTTPS).
   - Keep `5432` (PostgreSQL), `8080` (Airflow UI), and `8501` (Streamlit) bound to `127.0.0.1` as configured in [`docker-compose.yml`](docker-compose.yml).
2. **Clone & Configure Production Secrets**
   ```bash
   git clone https://github.com/Sushankmarathiya/Automated-Weather-Data-Engineering-Platform.git
   cd Automated-Weather-Data-Engineering-Platform
   cp .env.example .env
   ```
   Edit `.env`:
   - Set strong unique passwords for `POSTGRES_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `_AIRFLOW_WWW_USER_PASSWORD`, and `AIRFLOW__WEBSERVER__SECRET_KEY`.
   - Generate and uncomment `AIRFLOW__CORE__FERNET_KEY`:
     ```bash
     python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
     ```
   - Set `ENVIRONMENT=production` and `LOG_FORMAT=json`.
   - Configure S3 (`S3_ENABLED=true`, `S3_BUCKET_NAME=...`) using an attached EC2 Instance Profile IAM Role.
3. **Build & Start All Containers**
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
   Confirm `postgres`, `airflow-metadata-db`, `airflow-webserver`, `airflow-scheduler`, `dataflow-app`, and `streamlit` reach `healthy` (`airflow-init` exits `0`).
4. **Expose Safely via Reverse Proxy (TLS + Auth)**
   Terminate TLS at Caddy or Nginx routing:
   - `analytics.yourdomain.com` → `127.0.0.1:8501` (Streamlit)
   - `airflow.yourdomain.com` → `127.0.0.1:8080` (Airflow UI, IP-allowlisted or SSO/Basic-Auth gated)

---

## 3. Deployment Architecture B — Split AWS Managed Stack (Enterprise Scale)

When separating compute, storage, and database tiers for high availability:

1. **Data Lake**: Amazon S3 bucket hardened per [`AWS_SETUP.md`](AWS_SETUP.md).
2. **Data Warehouse**: Amazon RDS for PostgreSQL 16 in private subnets (`POSTGRES_SSLMODE=require`), initialized via `database/schema.sql` and `alembic upgrade head`.
3. **Orchestration**: **Amazon MWAA** (deploying `airflow/dags/weather_data_pipeline.py` + `ingestion/` + `transformation/` + `dbt_project/` into the MWAA S3 DAGs bucket) or **ECS EC2/Fargate** running `Dockerfile` target `airflow`.
4. **Analytics UI**: **AWS ECS Fargate** or **AWS App Runner** built from `Dockerfile` target `app` (non-root `USER dataflow`, built-in healthcheck on `/_stcore/health`) behind an Application Load Balancer.

---

## 4. Operational Upgrades & Backups

```bash
# 1. Apply zero-downtime Alembic database schema migrations
docker exec dataflow-app alembic upgrade head

# 2. Automated daily PostgreSQL logical backup (cron example)
docker exec dataflow-postgres pg_dump -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -Fc > "backup_$(date +%F).dump"

# 3. Rolling rebuild after repository updates
git pull origin main
docker compose up -d --build
```
