"""
lakehouse_pipeline_dag.py
=========================
End-to-end Airflow DAG for the Enterprise Data Lakehouse Pipeline.

Pipeline Flow:
  start
    │
    ├── ingest_api_to_s3          (Python: api_ingestion.py)
    │
    ├── copy_bronze_healthcare    (Snowflake: COPY INTO Bronze)
    ├── copy_bronze_financial     (Snowflake: COPY INTO Bronze)
    ├── copy_bronze_patients      (Snowflake: COPY INTO Bronze)
    │         │
    │         ▼
    ├── validate_bronze           (Python: data quality checks)
    │         │
    │         ▼
    ├── transform_silver_healthcare  (Snowflake: SP_MERGE_HEALTHCARE_TRANSACTIONS)
    ├── transform_silver_financial   (Snowflake: SP_MERGE_FINANCIAL_EVENTS)
    ├── transform_silver_patients    (PySpark: silver_transformations.py)
    │         │
    │         ▼
    ├── scd2_dim_patient          (Snowflake: SP_SCD2_PATIENT)
    │         │
    │         ▼
    ├── load_gold_facts           (Snowflake: SP_LOAD_FACT_TRANSACTIONS)
    ├── refresh_gold_aggregates   (Snowflake: SP_REFRESH_DAILY_SUMMARY)
    │         │
    │         ▼
    ├── validate_gold             (Python: data quality checks)
    │         │
    │         ▼
    └── notify_success / notify_failure
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger("lakehouse_pipeline")

# ─── DAG-Level Constants ──────────────────────────────────────────────────────
DAG_ID          = "lakehouse_pipeline"
SNOWFLAKE_CONN  = "snowflake_lakehouse"          # Airflow connection ID
ALERT_EMAIL     = Variable.get("ALERT_EMAIL", default_var="data-team@company.com")
SLACK_WEBHOOK   = Variable.get("SLACK_WEBHOOK_URL", default_var="")

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            [ALERT_EMAIL],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":  timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
}


# =============================================================================
# Python Callables
# =============================================================================
def generate_run_id(**context) -> str:
    """Generate a unique run ID and push to XCom."""
    run_id = f"run_{context['ds_nodash']}_{uuid.uuid4().hex[:8]}"
    context["task_instance"].xcom_push(key="pipeline_run_id", value=run_id)
    logger.info("Pipeline run_id: %s", run_id)
    return run_id


def ingest_api_to_s3(**context) -> dict:
    """Run api_ingestion.py to pull patient API data and upload to S3."""
    import subprocess
    import sys

    run_id = context["task_instance"].xcom_pull(
        task_ids="generate_run_id", key="pipeline_run_id"
    )
    cmd = [
        sys.executable, "ingestion/api_ingestion.py",
        "--config", "config/config.yaml",
        "--run_id", run_id,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    metrics = json.loads(result.stdout)
    context["task_instance"].xcom_push(key="api_metrics", value=metrics)
    logger.info("API ingestion metrics: %s", metrics)
    return metrics


def validate_layer(layer: str, threshold: float = 0.95, **context) -> str:
    """
    Run data quality checks for a given layer.
    Returns 'dq_pass' or 'dq_fail' branch name.
    """
    from data_quality.quality_checks import run_quality_checks

    run_id = context["task_instance"].xcom_pull(
        task_ids="generate_run_id", key="pipeline_run_id"
    )
    result = run_quality_checks(layer=layer, run_id=run_id)
    score  = result.get("overall_score", 0)

    context["task_instance"].xcom_push(key=f"{layer}_dq_score", value=score)
    logger.info("DQ score for %s layer: %.3f (threshold=%.3f)", layer, score, threshold)

    return f"dq_pass_{layer}" if score >= threshold else f"dq_fail_{layer}"


def notify_slack(status: str, **context) -> None:
    """Post pipeline status to Slack webhook."""
    if not SLACK_WEBHOOK:
        logger.warning("SLACK_WEBHOOK_URL not set — skipping Slack notification")
        return
    import requests as req
    dag_run = context["dag_run"]
    msg = {
        "text": (
            f":{'white_check_mark' if status == 'success' else 'red_circle'}: "
            f"*Lakehouse Pipeline* | {status.upper()}\n"
            f"Run: `{dag_run.run_id}` | Date: `{context['ds']}`"
        )
    }
    req.post(SLACK_WEBHOOK, json=msg, timeout=10)


def run_snowflake_procedure(procedure_sql: str, **context) -> dict:
    """Execute a Snowflake stored procedure via SnowflakeHook."""
    run_id = context["task_instance"].xcom_pull(
        task_ids="generate_run_id", key="pipeline_run_id"
    )
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)
    conn = hook.get_conn()
    try:
        cursor = conn.cursor()
        sql    = procedure_sql.format(run_id=run_id)
        cursor.execute(sql)
        result = cursor.fetchone()
        cursor.close()
        logger.info("Procedure result: %s", result)
        return {"sql": sql, "result": str(result), "run_id": run_id}
    finally:
        conn.close()


# =============================================================================
# DAG Definition
# =============================================================================
with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="End-to-end Data Lakehouse pipeline: Bronze → Silver → Gold",
    schedule_interval="0 2 * * *",    # Daily at 02:00 UTC
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "snowflake", "production"],
    doc_md=__doc__,
) as dag:

    # ── Setup ─────────────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)

    generate_run = PythonOperator(
        task_id="generate_run_id",
        python_callable=generate_run_id,
    )

    # ── Ingestion Layer ───────────────────────────────────────────────────────
    ingest_api = PythonOperator(
        task_id="ingest_api_to_s3",
        python_callable=ingest_api_to_s3,
    )

    copy_healthcare = SnowflakeOperator(
        task_id="copy_bronze_healthcare",
        snowflake_conn_id=SNOWFLAKE_CONN,
        sql="""
            COPY INTO BRONZE.RAW_HEALTHCARE_TRANSACTIONS
            FROM @BRONZE.STG_HEALTHCARE
            FILE_FORMAT = (FORMAT_NAME = BRONZE.FF_CSV)
            ON_ERROR = CONTINUE PURGE = FALSE;
        """,
    )

    copy_financial = SnowflakeOperator(
        task_id="copy_bronze_financial",
        snowflake_conn_id=SNOWFLAKE_CONN,
        sql="""
            COPY INTO BRONZE.RAW_FINANCIAL_EVENTS
            FROM @BRONZE.STG_FINANCIAL
            FILE_FORMAT = (FORMAT_NAME = BRONZE.FF_JSON)
            ON_ERROR = CONTINUE PURGE = FALSE;
        """,
    )

    copy_patients = SnowflakeOperator(
        task_id="copy_bronze_patients",
        snowflake_conn_id=SNOWFLAKE_CONN,
        sql="""
            COPY INTO BRONZE.RAW_PATIENT_API
            FROM @BRONZE.STG_PATIENT_API
            FILE_FORMAT = (FORMAT_NAME = BRONZE.FF_JSON)
            ON_ERROR = CONTINUE PURGE = FALSE;
        """,
    )

    # ── Bronze DQ Gate ────────────────────────────────────────────────────────
    validate_bronze_task = BranchPythonOperator(
        task_id="validate_bronze",
        python_callable=validate_layer,
        op_kwargs={"layer": "bronze", "threshold": 0.90},
    )

    dq_pass_bronze = EmptyOperator(task_id="dq_pass_bronze")
    dq_fail_bronze = PythonOperator(
        task_id="dq_fail_bronze",
        python_callable=notify_slack,
        op_kwargs={"status": "dq_failure_bronze"},
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── Silver Layer ──────────────────────────────────────────────────────────
    transform_healthcare = PythonOperator(
        task_id="transform_silver_healthcare",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL SILVER.SP_MERGE_HEALTHCARE_TRANSACTIONS()"},
    )

    transform_financial = PythonOperator(
        task_id="transform_silver_financial",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL SILVER.SP_MERGE_FINANCIAL_EVENTS()"},
    )

    transform_patients = PythonOperator(
        task_id="transform_silver_patients",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL SILVER.SP_MERGE_PATIENTS()"},
    )

    # ── Gold Layer ────────────────────────────────────────────────────────────
    scd2_patient = PythonOperator(
        task_id="scd2_dim_patient",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL GOLD.SP_SCD2_PATIENT('{run_id}')"},
    )

    load_facts = PythonOperator(
        task_id="load_gold_facts",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL GOLD.SP_LOAD_FACT_TRANSACTIONS('{run_id}')"},
    )

    refresh_agg = PythonOperator(
        task_id="refresh_gold_aggregates",
        python_callable=run_snowflake_procedure,
        op_kwargs={"procedure_sql": "CALL GOLD.SP_REFRESH_DAILY_SUMMARY()"},
    )

    # ── Gold DQ Gate ──────────────────────────────────────────────────────────
    validate_gold_task = BranchPythonOperator(
        task_id="validate_gold",
        python_callable=validate_layer,
        op_kwargs={"layer": "gold", "threshold": 0.95},
    )

    dq_pass_gold = EmptyOperator(task_id="dq_pass_gold")
    dq_fail_gold = PythonOperator(
        task_id="dq_fail_gold",
        python_callable=notify_slack,
        op_kwargs={"status": "dq_failure_gold"},
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── Notifications ─────────────────────────────────────────────────────────
    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=notify_slack,
        op_kwargs={"status": "success"},
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    notify_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=notify_slack,
        op_kwargs={"status": "failure"},
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # =========================================================================
    # DAG Wiring
    # =========================================================================
    (
        start
        >> generate_run
        >> [ingest_api, copy_healthcare, copy_financial]
    )

    ingest_api >> copy_patients

    [copy_healthcare, copy_financial, copy_patients] >> validate_bronze_task
    validate_bronze_task >> [dq_pass_bronze, dq_fail_bronze]

    (
        dq_pass_bronze
        >> [transform_healthcare, transform_financial, transform_patients]
        >> scd2_patient
        >> [load_facts, refresh_agg]
        >> validate_gold_task
    )

    validate_gold_task >> [dq_pass_gold, dq_fail_gold]

    [dq_pass_gold, dq_fail_gold, dq_fail_bronze] >> [notify_success, notify_failure]

    [notify_success, notify_failure] >> end
