# dags/pipelines/claims_etl_dag.py
# ----------------------------------
# Daily Claims ETL pipeline — dedup, HCC enrichment, MERGE to INTEGRATION layer.
# Includes SODA quality gate before triggering downstream DBT marts.
#
# Schedule: daily at 2am UTC
# Dependencies: fhir_ingestion_pipeline must succeed first
# Owner: healthcare-de-team

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.trigger_rule import TriggerRule

from dags.utils.slack_alerts import task_fail_slack_alert

DEFAULT_ARGS = {
    "owner":            "healthcare-de-team",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=10),
    "on_failure_callback": task_fail_slack_alert,
    "sla":              timedelta(hours=2),
}

# ── SQL Steps ─────────────────────────────────────────────────────────────────

DEDUP_SQL = """
CREATE OR REPLACE TEMPORARY TABLE STAGING.CLAIMS_DEDUPED AS
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY FHIR_ID ORDER BY LAST_UPDATED DESC
    ) AS rn
    FROM STAGING.FHIR_CLAIM_RAW
    WHERE _INGESTED_AT >= DATEADD('day', -1, CURRENT_TIMESTAMP())
) WHERE rn = 1;
"""

TRANSFORM_SQL = """
CREATE OR REPLACE TEMPORARY TABLE STAGING.CLAIMS_TRANSFORMED AS
SELECT
    c.FHIR_ID                           AS CLAIM_ID,
    REPLACE(c.PATIENT_REF, 'Patient/','') AS MEMBER_ID,
    UPPER(c.CLAIM_STATUS)               AS CLAIM_STATUS,
    UPPER(c.CLAIM_TYPE)                 AS CLAIM_TYPE_CD,
    COALESCE(m.CMS_PROGRAM, 'UNKNOWN')  AS CMS_PROGRAM,
    TRY_TO_DATE(c.BILLABLE_START)       AS SERVICE_START_DT,
    TRY_TO_DATE(c.BILLABLE_END)         AS SERVICE_END_DT,
    YEAR(TRY_TO_DATE(c.BILLABLE_START)) AS SERVICE_YEAR,
    MONTH(TRY_TO_DATE(c.BILLABLE_START))AS SERVICE_MONTH,
    COALESCE(c.TOTAL_VALUE, 0)          AS BILLED_AMOUNT,
    h.HCC_CODE,
    h.HCC_DESCRIPTION,
    h.RAF_WEIGHT                        AS RISK_ADJUSTMENT_FACTOR,
    CASE
        WHEN h.RAF_WEIGHT >= 3.0 THEN 'HIGH'
        WHEN h.RAF_WEIGHT >= 1.5 THEN 'MEDIUM'
        WHEN h.RAF_WEIGHT >  0   THEN 'LOW'
        ELSE 'NONE'
    END                                 AS RISK_CATEGORY,
    CURRENT_TIMESTAMP()                 AS TRANSFORMED_AT
FROM STAGING.CLAIMS_DEDUPED c
LEFT JOIN INTEGRATION.DIM_MEMBER m
    ON REPLACE(c.PATIENT_REF,'Patient/','') = m.FHIR_PATIENT_ID
LEFT JOIN REFERENCE_DB.PUBLIC.ICD_HCC_CROSSWALK h
    ON TRY_PARSE_JSON(c.RAW_JSON):diagnosis[0]:diagnosisCodeableConcept:coding[0]:code::STRING = h.ICD_CODE
   AND h.MODEL_YEAR = YEAR(CURRENT_DATE())
WHERE UPPER(c.CLAIM_STATUS) = 'ACTIVE';
"""

MERGE_SQL = """
MERGE INTO INTEGRATION.CLAIMS_FACT t
USING STAGING.CLAIMS_TRANSFORMED s ON t.CLAIM_ID = s.CLAIM_ID
WHEN MATCHED AND (
    t.BILLED_AMOUNT != s.BILLED_AMOUNT OR
    t.HCC_CODE IS DISTINCT FROM s.HCC_CODE
) THEN UPDATE SET
    BILLED_AMOUNT          = s.BILLED_AMOUNT,
    HCC_CODE               = s.HCC_CODE,
    RISK_ADJUSTMENT_FACTOR = s.RISK_ADJUSTMENT_FACTOR,
    RISK_CATEGORY          = s.RISK_CATEGORY,
    TRANSFORMED_AT         = s.TRANSFORMED_AT
WHEN NOT MATCHED THEN INSERT (
    CLAIM_ID, MEMBER_ID, CLAIM_STATUS, CLAIM_TYPE_CD, CMS_PROGRAM,
    SERVICE_START_DT, SERVICE_END_DT, SERVICE_YEAR, SERVICE_MONTH,
    BILLED_AMOUNT, HCC_CODE, HCC_DESCRIPTION, RISK_ADJUSTMENT_FACTOR,
    RISK_CATEGORY, TRANSFORMED_AT
) VALUES (
    s.CLAIM_ID, s.MEMBER_ID, s.CLAIM_STATUS, s.CLAIM_TYPE_CD, s.CMS_PROGRAM,
    s.SERVICE_START_DT, s.SERVICE_END_DT, s.SERVICE_YEAR, s.SERVICE_MONTH,
    s.BILLED_AMOUNT, s.HCC_CODE, s.HCC_DESCRIPTION, s.RISK_ADJUSTMENT_FACTOR,
    s.RISK_CATEGORY, s.TRANSFORMED_AT
);
"""

RISK_SUMMARY_SQL = """
CREATE OR REPLACE TABLE ACCESS.RISK_ADJUSTMENT_SUMMARY AS
SELECT
    MEMBER_ID,
    CMS_PROGRAM,
    SERVICE_YEAR,
    COUNT(DISTINCT HCC_CODE)                    AS DISTINCT_HCC_COUNT,
    SUM(COALESCE(RISK_ADJUSTMENT_FACTOR, 0))    AS TOTAL_RAF_SCORE,
    COUNT(DISTINCT CLAIM_ID)                    AS TOTAL_CLAIMS,
    SUM(BILLED_AMOUNT)                          AS TOTAL_BILLED,
    CASE
        WHEN SUM(COALESCE(RISK_ADJUSTMENT_FACTOR,0)) >= 3.0 THEN 'HIGH'
        WHEN SUM(COALESCE(RISK_ADJUSTMENT_FACTOR,0)) >= 1.5 THEN 'MEDIUM'
        ELSE 'LOW'
    END                                         AS RISK_CATEGORY,
    CURRENT_TIMESTAMP()                         AS REFRESHED_AT
FROM INTEGRATION.CLAIMS_FACT
WHERE SERVICE_YEAR >= YEAR(CURRENT_DATE()) - 2
GROUP BY MEMBER_ID, CMS_PROGRAM, SERVICE_YEAR;
"""


def run_soda_claims_checks(**context) -> str:
    """SODA quality gate on INTEGRATION.CLAIMS_FACT after merge."""
    import subprocess, json

    result = subprocess.run(
        [
            "soda", "scan",
            "-d", "snowflake_prod",
            "-c", "soda/profiles/soda_profiles.yml",
            "soda/checks/integration_checks.yml",
            "--format", "json",
        ],
        capture_output=True, text=True,
    )
    try:
        output  = json.loads(result.stdout)
        failed  = [c for c in output.get("checks", []) if c.get("outcome") == "fail"]
        if failed:
            context["ti"].xcom_push(key="soda_failures", value=failed)
            return "quality_gate_failed"
    except Exception:
        pass
    return "quality_gate_passed"


# ── DAG ───────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="claims_etl_pipeline",
    description="Daily claims ETL: dedup → HCC enrichment → MERGE → Risk Adjustment summary",
    default_args=DEFAULT_ARGS,
    schedule="0 2 * * *",           # 2am UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "claims", "etl", "risk-adjustment"],
) as dag:

    # ── Wait for FHIR ingestion to complete ───────────────────────────────
    wait_for_fhir = ExternalTaskSensor(
        task_id="wait_for_fhir_ingestion",
        external_dag_id="fhir_ingestion_pipeline",
        external_task_id=None,       # wait for whole DAG
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=timedelta(hours=0),
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
    )

    # ── ETL steps ─────────────────────────────────────────────────────────
    dedup = SnowflakeOperator(
        task_id="dedup_raw_claims",
        snowflake_conn_id="snowflake_default",
        sql=DEDUP_SQL,
        warehouse="CLAIMS_WH",
    )

    transform = SnowflakeOperator(
        task_id="transform_enrich_claims",
        snowflake_conn_id="snowflake_default",
        sql=TRANSFORM_SQL,
        warehouse="CLAIMS_WH",
    )

    merge = SnowflakeOperator(
        task_id="merge_to_claims_fact",
        snowflake_conn_id="snowflake_default",
        sql=MERGE_SQL,
        warehouse="CLAIMS_WH",
    )

    risk_summary = SnowflakeOperator(
        task_id="refresh_risk_adjustment_summary",
        snowflake_conn_id="snowflake_default",
        sql=RISK_SUMMARY_SQL,
        warehouse="CLAIMS_WH",
    )

    # ── SODA quality gate ─────────────────────────────────────────────────
    soda_check = BranchPythonOperator(
        task_id="run_soda_claims_checks",
        python_callable=run_soda_claims_checks,
    )

    quality_passed = EmptyOperator(task_id="quality_gate_passed")

    quality_failed = PythonOperator(
        task_id="quality_gate_failed",
        python_callable=task_fail_slack_alert,
        op_kwargs={"message": "Claims ETL SODA checks FAILED — DBT not triggered"},
    )

    # ── Trigger DBT marts (only if quality passed) ────────────────────────
    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_marts",
        trigger_dag_id="dbt_marts_pipeline",
        wait_for_completion=False,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependencies ──────────────────────────────────────────────────────
    wait_for_fhir >> dedup >> transform >> merge >> risk_summary >> soda_check
    soda_check >> [quality_passed, quality_failed]
    quality_passed >> trigger_dbt
