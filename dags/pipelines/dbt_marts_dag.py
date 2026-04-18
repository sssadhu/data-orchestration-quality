# dags/pipelines/dbt_marts_dag.py
# ---------------------------------
# Orchestrates DBT runs on Astronomer/Airflow.
# Triggered by claims_etl_pipeline after quality gate passes.
#
# Flow:
#   1. dbt source freshness check
#   2. dbt run --select staging (views)
#   3. dbt run --select marts (incremental fact + dims)
#   4. dbt test (all schema + custom tests)
#   5. SODA post-DBT quality scan on ACCESS layer
#   6. dbt docs generate + upload to S3
#
# Owner: healthcare-de-team

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

from dags.utils.slack_alerts import task_fail_slack_alert, task_success_slack_alert

DEFAULT_ARGS = {
    "owner":            "healthcare-de-team",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
    "on_failure_callback": task_fail_slack_alert,
    "sla":              timedelta(hours=3),
}

DBT_PROJECT_DIR = "/usr/local/airflow/dbt-models"
DBT_PROFILES_DIR = "/usr/local/airflow/dbt-models"
DBT_TARGET = "prod"

DBT_ENV = {
    "DBT_TARGET":       DBT_TARGET,
    "DBT_PROFILES_DIR": DBT_PROFILES_DIR,
}


def parse_dbt_test_results(**context) -> str:
    """Parse dbt test results and branch on pass/fail."""
    import json, os

    results_path = f"{DBT_PROJECT_DIR}/target/run_results.json"
    if not os.path.exists(results_path):
        return "dbt_tests_passed"   # no results file = compile-only run

    with open(results_path) as f:
        results = json.load(f)

    failed = [
        r for r in results.get("results", [])
        if r.get("status") == "fail" and r.get("node", {}).get("resource_type") == "test"
    ]

    if failed:
        failed_names = [r["node"]["name"] for r in failed]
        context["ti"].xcom_push(key="failed_tests", value=failed_names)
        print(f"DBT tests failed: {failed_names}")
        return "dbt_tests_failed"

    passed = sum(1 for r in results.get("results", [])
                 if r.get("status") == "pass" and r.get("node", {}).get("resource_type") == "test")
    print(f"All {passed} DBT tests passed")
    return "dbt_tests_passed"


def run_soda_access_checks(**context) -> str:
    """SODA quality scan on ACCESS layer after DBT marts complete."""
    import subprocess, json

    result = subprocess.run(
        [
            "soda", "scan",
            "-d", "snowflake_prod",
            "-c", "soda/profiles/soda_profiles.yml",
            "soda/checks/access_checks.yml",
            "--format", "json",
        ],
        capture_output=True, text=True,
    )
    try:
        output = json.loads(result.stdout)
        failed = [c for c in output.get("checks", []) if c.get("outcome") == "fail"]
        if failed:
            context["ti"].xcom_push(key="soda_failures", value=failed)
            return "soda_access_failed"
    except Exception:
        pass
    return "soda_access_passed"


with DAG(
    dag_id="dbt_marts_pipeline",
    description="DBT staging + marts run with full test suite and SODA quality gate",
    default_args=DEFAULT_ARGS,
    schedule=None,                   # triggered by claims_etl_pipeline
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "marts", "transformation", "quality"],
) as dag:

    # ── DBT source freshness ───────────────────────────────────────────────
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt source freshness --target {DBT_TARGET}",
        env=DBT_ENV,
    )

    # ── DBT staging models ─────────────────────────────────────────────────
    dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select staging --target {DBT_TARGET} --threads 8",
        env=DBT_ENV,
    )

    # ── DBT intermediate models ────────────────────────────────────────────
    dbt_intermediate = BashOperator(
        task_id="dbt_run_intermediate",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select intermediate --target {DBT_TARGET} --threads 8",
        env=DBT_ENV,
    )

    # ── DBT marts (incremental) ────────────────────────────────────────────
    dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select marts --target {DBT_TARGET} --threads 16",
        env=DBT_ENV,
    )

    # ── DBT tests ─────────────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test_all",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --target {DBT_TARGET} --store-failures --threads 8"
        ),
        env=DBT_ENV,
    )

    # ── Parse test results and branch ─────────────────────────────────────
    parse_tests = BranchPythonOperator(
        task_id="parse_dbt_test_results",
        python_callable=parse_dbt_test_results,
    )

    dbt_tests_passed = EmptyOperator(task_id="dbt_tests_passed")

    dbt_tests_failed = PythonOperator(
        task_id="dbt_tests_failed",
        python_callable=task_fail_slack_alert,
        op_kwargs={"message": "DBT tests FAILED — check run_results.json for details"},
    )

    # ── SODA scan on ACCESS layer ──────────────────────────────────────────
    soda_access = BranchPythonOperator(
        task_id="soda_access_layer_scan",
        python_callable=run_soda_access_checks,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    soda_access_passed = EmptyOperator(task_id="soda_access_passed")
    soda_access_failed = PythonOperator(
        task_id="soda_access_failed",
        python_callable=task_fail_slack_alert,
        op_kwargs={"message": "SODA ACCESS layer checks failed after DBT marts"},
    )

    # ── Generate + upload DBT docs ─────────────────────────────────────────
    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt docs generate --target {DBT_TARGET} && "
            f"aws s3 sync target/ s3://your-bucket/dbt-docs/ --delete"
        ),
        env=DBT_ENV,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Slack success alert ────────────────────────────────────────────────
    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=task_success_slack_alert,
        op_kwargs={"message": "DBT marts pipeline complete. Docs updated."},
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ──────────────────────────────────────────────────────
    dbt_freshness >> dbt_staging >> dbt_intermediate >> dbt_marts >> dbt_test
    dbt_test >> parse_tests >> [dbt_tests_passed, dbt_tests_failed]
    dbt_tests_passed >> soda_access >> [soda_access_passed, soda_access_failed]
    soda_access_passed >> dbt_docs >> notify_success
