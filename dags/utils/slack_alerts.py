# dags/utils/slack_alerts.py
# ----------------------------
# Slack notification callbacks for Airflow task success/failure.
# Used as on_failure_callback across all DAGs.

from __future__ import annotations
from airflow.hooks.base import BaseHook
from airflow.utils.context import Context
import requests


def _send_slack(message: str, color: str = "danger") -> None:
    """Send a message to Slack via webhook."""
    try:
        conn = BaseHook.get_connection("slack_alerts")
        webhook_url = conn.password

        payload = {
            "attachments": [{
                "color": color,
                "text":  message,
                "footer": "Airflow | Data Platform",
            }]
        }
        requests.post(webhook_url, json=payload, timeout=10)
    except Exception as e:
        print(f"Slack alert failed: {e}")


def task_fail_slack_alert(context: Context = None, message: str = None, **kwargs) -> None:
    """Called on task failure — sends Slack alert with DAG/task details."""
    if context:
        dag_id  = context["dag"].dag_id
        task_id = context["task_instance"].task_id
        run_id  = context["run_id"]
        log_url = context["task_instance"].log_url
        msg = (
            f":red_circle: *Pipeline Failed*\n"
            f"*DAG:* `{dag_id}`\n"
            f"*Task:* `{task_id}`\n"
            f"*Run:* `{run_id}`\n"
            f"<{log_url}|View Logs>"
        )
    else:
        msg = f":red_circle: *Alert:* {message or 'Pipeline failure'}"

    _send_slack(msg, color="danger")


def task_success_slack_alert(context: Context = None, message: str = None, **kwargs) -> None:
    """Called on pipeline success."""
    if context:
        dag_id = context["dag"].dag_id
        msg = f":large_green_circle: *Pipeline Complete:* `{dag_id}`"
    else:
        msg = f":large_green_circle: {message or 'Pipeline complete'}"

    _send_slack(msg, color="good")


# dags/utils/snowflake_utils.py
# ------------------------------
# Shared Snowflake helpers used across DAGs.

from __future__ import annotations
from datetime import datetime, timezone, timedelta
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


def get_watermark(hook: SnowflakeHook, resource_type: str, lookback_hours: int = 1) -> str:
    """
    Get last successful watermark from audit table.
    Falls back to lookback_hours ago on first run.
    """
    result = hook.get_first(
        """
        SELECT MAX(LAST_UPDATED_TS)
        FROM PIPELINE_AUDIT.FHIR_WATERMARKS
        WHERE RESOURCE_TYPE = %s
        """,
        parameters=(resource_type,),
    )
    if result and result[0]:
        return result[0].isoformat()
    return (datetime.now(timezone.utc) - timedelta(hours=lookback_hours)).isoformat()


def update_watermark(hook: SnowflakeHook, resource_type: str, watermark: str) -> None:
    """Update watermark after successful ingestion."""
    hook.run(
        """
        MERGE INTO PIPELINE_AUDIT.FHIR_WATERMARKS t
        USING (SELECT %s AS RESOURCE_TYPE, %s::TIMESTAMP_TZ AS LAST_UPDATED_TS) s
          ON t.RESOURCE_TYPE = s.RESOURCE_TYPE
        WHEN MATCHED THEN UPDATE SET LAST_UPDATED_TS = s.LAST_UPDATED_TS
        WHEN NOT MATCHED THEN INSERT (RESOURCE_TYPE, LAST_UPDATED_TS)
            VALUES (s.RESOURCE_TYPE, s.LAST_UPDATED_TS)
        """,
        parameters=(resource_type, watermark),
    )
