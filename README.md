# Data Orchestration & Quality Framework

Production-grade data orchestration and quality platform built on
Apache Airflow (Astronomer), SODA Data Quality, and DBT.
Orchestrates the full enterprise data pipeline stack — FHIR ingestion,
Kafka streaming, Claims ETL, DBT transformations, and automated quality checks.

## Stack

| Layer | Technology |
|-------|-----------|
| Orchestration | Apache Airflow 2.8 on Astronomer |
| Data Quality | SODA Core + SODA Cloud |
| Transformation | DBT Core (triggered via Airflow) |
| Compute | Snowflake (multi-warehouse) |
| Containerization | Docker + Astronomer CLI |
| CI/CD | GitHub Actions |
| Alerting | Slack + PagerDuty via Airflow |

## Architecture

```
Astronomer (managed Airflow)
│
├── DAG: fhir_ingestion_pipeline        (hourly)
│     └── FHIR API → Snowflake STAGING
│         └── SODA quality check
│
├── DAG: claims_etl_pipeline            (daily 2am)
│     ├── Claims dedup + HCC enrichment
│     ├── MERGE → INTEGRATION.CLAIMS_FACT
│     ├── SODA quality check
│     └── Trigger: dbt_marts_pipeline
│
├── DAG: dbt_marts_pipeline             (daily 4am)
│     ├── dbt source freshness
│     ├── dbt run --select marts
│     ├── dbt test
│     └── SODA post-dbt quality check
│
├── DAG: kafka_health_monitor           (every 15min)
│     └── Consumer lag check + alert
│
└── DAG: data_quality_full_scan         (weekly Sunday)
      └── Full SODA scan across all tables
```

## Structure

```
data-orchestration-quality/
├── dags/
│   ├── pipelines/
│   │   ├── fhir_ingestion_dag.py       # FHIR → Snowflake orchestration
│   │   ├── claims_etl_dag.py           # Claims ETL + quality gate
│   │   ├── dbt_marts_dag.py            # DBT run + test orchestration
│   │   └── kafka_monitor_dag.py        # Kafka consumer lag monitoring
│   ├── sensors/
│   │   └── snowflake_data_sensor.py    # Custom sensor: wait for data
│   └── utils/
│       ├── slack_alerts.py             # Slack notification callbacks
│       └── snowflake_utils.py          # Shared Snowflake helpers
├── soda/
│   ├── checks/
│   │   ├── staging_checks.yml          # STAGING layer quality checks
│   │   ├── integration_checks.yml      # INTEGRATION layer checks
│   │   └── access_checks.yml           # ACCESS/marts checks
│   └── profiles/
│       └── soda_profiles.yml           # Snowflake connection profile
├── astronomer/
│   ├── Dockerfile                      # Custom Astronomer image
│   ├── packages.txt                    # OS packages
│   ├── requirements.txt                # Python packages
│   └── airflow_settings.yaml          # Local dev connections/variables
├── docker/
│   └── docker-compose.override.yml    # Local dev overrides
├── tests/
│   └── test_dags.py                   # DAG integrity tests
└── .github/workflows/
    └── deploy_astronomer.yml          # CI/CD: test + deploy to Astronomer
```

## Quick Start

```bash
# Install Astronomer CLI
brew install astro

# Start local Airflow
astro dev start

# Access Airflow UI
open http://localhost:8080
# user: admin / pass: admin

# Run SODA check locally
soda scan -d snowflake_prod -c soda/profiles/soda_profiles.yml soda/checks/staging_checks.yml

# Run DAG tests
pytest tests/test_dags.py -v

# Deploy to Astronomer Cloud
astro deploy
```

## Connections Required (Airflow)

| Connection ID | Type | Used By |
|--------------|------|---------|
| `snowflake_default` | Snowflake | All DAGs |
| `slack_alerts` | Slack webhook | Alert callbacks |
| `fhir_api` | HTTP | FHIR ingestion DAG |
| `kafka_confluent` | Kafka | Kafka monitor DAG |
| `soda_cloud` | HTTP | SODA scan DAGs |
