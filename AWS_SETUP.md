# AWS S3 Data Lake Setup & Operations Guide

DATAFLOW implements a three-layer **Cloud Data Lake on Amazon S3** integrated directly with Python ingestion (`ingestion/s3_storage.py`), Bronze persistence (`ingestion/raw_storage.py`), Silver transformation (`transformation/transform.py`), and Airflow reporting (`transformation/pipeline_tasks.py`).

---

## 1. Data Lake Architecture (Raw -> Processed -> Analytics)

```text
s3://<S3_BUCKET_NAME>/
├── raw/
│   └── weather/
│       └── year=2026/
│           └── month=12/
│               └── day=15/
│                   └── location=delhi/
│                       └── weather_data.json      # Original immutable API JSON + timestamps
├── processed/
│   └── weather/
│       └── year=2026/
│           └── month=12/
│               └── day=15/
│                   └── run_id=<run_id>/
│                       └── weather_silver.parquet # Cleaned & UTC-standardized Parquet
└── analytics/
    └── weather/
        └── year=2026/
            └── month=12/
                └── day=15/
                    └── pipeline_report_<run_id>.json
```

### Reliability & Security Features Implemented
- **Integrity Validation**: Every upload includes Base64 `ContentMD5` headers, `payload-sha256` metadata, post-upload ETag verification, and `head_object` `ContentLength` verification (`S3_VALIDATE_UPLOAD=true`).
- **Transient Retry & Backoff**: Boto3 network/timeout errors and HTTP `429`/`5xx` S3 responses retry with exponential backoff via `tenacity`.
- **Resilient Local Fallback**: When S3 is unreachable, disabled, or lacks credentials, partitioned artifacts are atomically written to `S3_LOCAL_FALLBACK_DIR` (`data/lake/` by default) unless `S3_FALLBACK_TO_LOCAL=false`.
- **Credential Hygiene**: Static access keys are never placed in source code; Boto3 resolves IAM Roles or environment credentials automatically.

---

## 2. Create & Harden the S3 Bucket (AWS CLI)

Choose a globally unique bucket name (for example `dataflow-weather-lake-prod-<account-id>`) and region (`ap-south-1` recommended for Indian city workloads):

```bash
export BUCKET_NAME="dataflow-weather-lake-prod"
export AWS_REGION="ap-south-1"

# 1. Create the bucket
aws s3api create-bucket \
  --bucket "${BUCKET_NAME}" \
  --region "${AWS_REGION}" \
  --create-bucket-configuration LocationConstraint="${AWS_REGION}"

# 2. Block all public access
aws s3api put-public-access-block \
  --bucket "${BUCKET_NAME}" \
  --public-access-block-configuration \
    "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

# 3. Enable bucket versioning (preserves historical snapshots if re-ingested)
aws s3api put-bucket-versioning \
  --bucket "${BUCKET_NAME}" \
  --versioning-configuration Status=Enabled

# 4. Enforce default server-side encryption (SSE-S3 AES256 or swap to aws:kms)
aws s3api put-bucket-encryption \
  --bucket "${BUCKET_NAME}" \
  --server-side-encryption-configuration '{
    "Rules": [{
      "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"},
      "BucketKeyEnabled": true
    }]
  }'
```

### Recommended Cost-Optimization Lifecycle Policy
Save as `lifecycle.json` and apply it so older Raw JSON files tier down to Glacier:

```json
{
  "Rules": [
    {
      "ID": "RawWeatherTiering",
      "Status": "Enabled",
      "Filter": { "Prefix": "raw/weather/" },
      "Transitions": [
        { "Days": 30, "StorageClass": "STANDARD_IA" },
        { "Days": 90, "StorageClass": "GLACIER_IR" }
      ],
      "NoncurrentVersionExpiration": { "NoncurrentDays": 90 }
    }
  ]
}
```

```bash
aws s3api put-bucket-lifecycle-configuration \
  --bucket "${BUCKET_NAME}" \
  --lifecycle-configuration file://lifecycle.json
```

---

## 3. IAM Permissions (Least Privilege)

Attach this policy to the **IAM Role** used by your compute runtime (EC2 Instance Profile, ECS Task Role, or EKS IRSA Service Account) or to a dedicated pipeline IAM user in development:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListWeatherBucketPrefixes",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::dataflow-weather-lake-prod"
    },
    {
      "Sid": "ReadWriteDataLakeLayers",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:GetObject",
        "s3:HeadObject"
      ],
      "Resource": [
        "arn:aws:s3:::dataflow-weather-lake-prod/raw/*",
        "arn:aws:s3:::dataflow-weather-lake-prod/processed/*",
        "arn:aws:s3:::dataflow-weather-lake-prod/analytics/*"
      ]
    }
  ]
}
```

> **Security Note:** Never commit `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` to `.env.example`, `docker-compose.yml`, or Git. In AWS production environments, rely on IAM Roles (no static keys at all). For local developer workstations outside IAM Roles, authenticate via `aws sso login` or export short-lived environment credentials in your local `.env` (already gitignored).

---

## 4. Application Environment Configuration (`.env`)

Configure the S3 variables documented in `.env.example`:

### Option A — Real AWS S3 (Production / EC2 / ECS)
```env
S3_ENABLED=true
S3_BUCKET_NAME=dataflow-weather-lake-prod
AWS_REGION=ap-south-1
S3_VALIDATE_UPLOAD=true
S3_FALLBACK_TO_LOCAL=true
S3_SSE_ALGORITHM=AES256
# Leave S3_ENDPOINT_URL unset for standard AWS S3
```

### Option B — LocalStack (Free Local S3 Emulation)
`docker-compose.yml` includes an optional `localstack` service under the `aws-local` profile:

1. Start LocalStack S3:
   ```powershell
   docker-compose --profile aws-local up -d localstack
   ```
2. Add LocalStack configuration to your local `.env`:
   ```env
   S3_ENABLED=true
   S3_BUCKET_NAME=dataflow-weather-lake
   AWS_REGION=ap-south-1
   S3_ENDPOINT_URL=http://localhost:4566
   AWS_ACCESS_KEY_ID=test
   AWS_SECRET_ACCESS_KEY=test
   S3_FALLBACK_TO_LOCAL=true
   ```
   *(When running Airflow/Streamlit inside Docker containers talking to the `localstack` container, use `S3_ENDPOINT_URL=http://localstack:4566`.)*
3. Bootstrap the bucket and run a live LocalStack roundtrip test:
   ```powershell
   .\.venv\Scripts\python.exe -c "from ingestion.s3_storage import S3DataLakeStorage; print('Created:', S3DataLakeStorage().ensure_bucket_exists())"
   .\.venv\Scripts\python.exe -m pytest tests/test_s3_data_lake.py -v
   ```

---

## 5. Installing Dependencies & Running Tests

Install `boto3` and `botocore` from `requirements.txt`:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Run mocked S3 unit tests (no AWS credentials or network required):

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_s3_data_lake.py -m "not integration" -v
```
