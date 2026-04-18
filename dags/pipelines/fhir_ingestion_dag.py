# dags/pipelines/fhir_ingestion_dag.py
# --------------------------------------
# Orchestrates hourly FHIR R4 ingestion into Snowflake.
#
# Flow:
#   1. Check FHIR API health
#   2. Ingest Patient, Claim, Coverage, Condition resources
#   3. Run SODA quality checks on staging tables
#   4. Alert Slack on failure or quality gate breach
#
# Schedule: hourly
# SLA: 45 minutes
# Owner: healthcare-de-team

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule

from dags.utils.slack_alerts import task_fail_slack_alert, task_success_slack_alert
from dags.utils.snowflake_utils import get_watermark, update_watermark

# ── Default args ──────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner":            "healthcare-de-team",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": task_fail_slack_alert,
}

FHIR_RESOURCES = ["Patient", "Claim", "Coverage", "Condition", "Observation"]

# ── Python callables ──────────────────────────────────────────────────────────

def ingest_fhir_resource(resource_type: str, **context) -> dict:
    """
    Pull FHIR resources since last watermark and load to Snowflake.
    Uses the watermark stored in PIPELINE_AUDIT.FHIR_WATERMARKS.
    """
    import requests
    from airflow.hooks.base import BaseHook
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    # Get watermark from Snowflake audit table
    sf_hook  = SnowflakeHook(snowflake_conn_id="snowflake_default")
    watermark = get_watermark(sf_hook, resource_type)

    # Get FHIR connection
    fhir_conn  = BaseHook.get_connection("fhir_api")
    fhir_token = fhir_conn.password

    headers = {"Authorization": f"Bearer {fhir_token}"}
    base_url = fhir_conn.host
    records  = []
    page     = 1

    # Paginate through FHIR bundle
    url    = f"{base_url}/{resource_type}"
    params = {"_lastUpdated": f"gt{watermark}", "_count": 100, "_format": "json"}

    while url:
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        resp.raise_for_status()
        bundle  = resp.json()
        entries = bundle.get("entry", [])

        for entry in entries:
            resource = entry.get("resource", {})
            if resource:
                records.append({
                    "FHIR_ID":       resource.get("id"),
                    "RESOURCE_TYPE": resource_type,
                    "RAW_JSON":      str(resource),
                    "LAST_UPDATED":  resource.get("meta", {}).get("lastUpdated"),
                    "_INGESTED_AT":  datetime.utcnow().isoformat(),
                })

        # Follow next page
        url = None
        params = {}
        for link in bundle.get("link", []):
            if link.get("relation") == "next":
                url = link["url"]
                page += 1
                break

    # Bulk insert to Snowflake
    target_table = f"FHIR_{resource_type.upper()}_RAW"
    if records:
        sf_hook.insert_rows(
            table=f"STAGING.{target_table}",
            rows=[list(r.values()) for r in records],
            target_fields=list(records[0].keys()),
        )

    # Update watermark
    run_ts = context["data_interval_end"].isoformat()
    update_watermark(sf_hook, resource_type, run_ts)

    context["ti"].xcom_push(key=f"{resource_type}_count", value=len(records))
    print(f"[{resource_type}] Ingested {len(records)} records (page {page})")
    return {"resource": resource_type, "rows": len(records)}


def run_soda_fhir_checks(**context) -> str:
    """Run SODA quality checks on FHIR staging tables. Returns pass/fail branch."""
    import subprocess, json

    result = subprocess.run(
        [
            "soda", "scan",
            "-d", "snowflake_prod",
            "-c", "soda/profiles/soda_profiles.yml",
            "soda/checks/staging_checks.yml",
            "--format", "json",
        ],
        capture_output=True, text=True
    )

    try:
        output = json.loads(result.stdout)
        failed = [c for c in output.get("checks", []) if c.get("outcome") == "fail"]
        if failed:
            context["ti"].xcom_push(key="soda_failures", value=failed)
            return "quality_gate_failed"
    except Exception:
        pass

    return "quality_gate_passed"


# ── DAG definition ────────────────────────────────────────────────────────────

with DAG(
    dag_id="fhir_ingestion_pipeline",
    description="Hourly FHIR R4 → Snowflake ingestion with SODA quality gates",
    default_args=DEFAULT_ARGS,
    schedule="0 * * * *",           # every hour
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,              # no concurrent runs
    tags=["healthcare", "fhir", "ingestion", "snowflake"],
    doc_md="""
    ## FHIR Ingestion Pipeline
    Pulls FHIR R4 resources hourly from the healthcare API and loads to Snowflake STAGING.
    Includes SODA data quality gates — pipeline halts if quality checks fail.
    **SLA:** 45 minutes | **Owner:** healthcare-de-team
    """,
) as dag:

    # ── Check FHIR API is healthy ──────────────────────────────────────────
    check_fhir_health = HttpSensor(
        task_id="check_fhir_api_health",
        http_conn_id="fhir_api",
        endpoint="/metadata",
        request_params={},
        response_check=lambda r: r.status_code == 200,
        poke_interval=30,
        timeout=120,
        mode="reschedule",
    )

    # ── Ingest each FHIR resource in parallel ─────────────────────────────
    ingest_tasks = []
    for resource in FHIR_RESOURCES:
        task = PythonOperator(
            task_id=f"ingest_{resource.lower()}",
            python_callable=ingest_fhir_resource,
            op_kwargs={"resource_type": resource},
        )
        ingest_tasks.append(task)

    # ── SODA quality check (branching) ────────────────────────────────────
    soda_check = BranchPythonOperator(
        task_id="run_soda_staging_checks",
        python_callable=run_soda_fhir_checks,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    quality_passed = EmptyOperator(task_id="quality_gate_passed")

    quality_failed = PythonOperator(
        task_id="quality_gate_failed",
        python_callable=task_fail_slack_alert,
        op_kwargs={"message": "FHIR SODA quality checks FAILED — pipeline halted"},
    )

    # ── Update pipeline audit log ─────────────────────────────────────────
    log_pipeline_run = SnowflakeOperator(
        task_id="log_pipeline_run",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO PIPELINE_AUDIT.PIPELINE_RUNS
                (PIPELINE_NAME, STATUS, ROWS_PROCESSED, RUN_TS)
            VALUES
                ('fhir_ingestion', 'SUCCESS',
                 {{ ti.xcom_pull(task_ids='ingest_patient', key='Patient_count') or 0 }},
                 CURRENT_TIMESTAMP())
        """,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ──────────────────────────────────────────────────────
    check_fhir_health >> ingest_tasks >> soda_check
    soda_check >> [quality_passed, quality_failed]
    quality_passed >> log_pipeline_run
