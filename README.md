# Policies ETL Pipeline (Airflow + Postgres + Great Expectations)

## What It Does

A production-style ETL pipeline that ingests insurance policy data and enforces
data quality before loading into a warehouse.

**Flow:**

Extract → Transform → Validate → Load (idempotent upsert)

graph LR
  raw[Raw Policies JSON]
  etl[policies_etl DAG]
  table[warehouse.fact_policies]

  raw --> etl --> table

---

## Architecture

### Local Development
- `run_local.py`
- No Airflow required
- Uses SQLite or local Postgres
- Fast iteration and debugging

### Orchestration
- Apache Airflow (Dockerized)
- Task-level SLAs and retries
- Data quality enforced as a first-class DAG task

### Storage
- Postgres data warehouse
- Fact table with idempotent upserts
- Metadata tables for data quality and SLA tracking

---

## Key Engineering Choices

### Idempotent Loads
- `ON CONFLICT` upserts ensure safe replays
- No duplicate data on reruns

### Data Quality Tiers
- **Critical checks**: fail the pipeline
- **Warning checks**: alert but allow downstream load
- Implemented using Great Expectations

### Persisted Validation Results
- All validation outcomes stored in `dq_validation_results`
- Enables historical analysis and alerting

### Replay / Backfill Strategy
- Deterministic replays via upserts
- Optional date-based deletes for controlled backfills
- Manual or scheduled backfills supported

---

## How to Run Locally

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python run_local.py
```

## How to Run in Docker (Airflow)

```bash
docker compose up --build
```

Then:

Open the Airflow UI at http://localhost:8080

Verify the policies_etl DAG appears

Trigger a DAG run

## Testing
pytest -q

Test Coverage Includes:
- Extract logic
- Transform logic
- Data validation
- Static count validation
- Warning vs critical behavior

## Data Quality

### Expectations Covered
- Row count > 0
- Required columns present
- Non-null constraints
- Numeric bounds on premiums

### Alerting
- Warning thresholds emit alerts (log-based placeholder)
- Critical failures block the pipeline

### Metadata Storage
- Validation outcomes stored in `dq_validation_results`
- Includes DAG run metadata and failure counts

## Future Enhancements
- Slack / PagerDuty integration
- Partition-aware deletes for large replays
- CI pipeline (GitHub Actions)
- Schema drift detection
- Metrics export to Grafana / CloudWatch
