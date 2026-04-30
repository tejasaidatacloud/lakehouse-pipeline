"""
monitoring_utils.py
===================
Pipeline health monitoring and alerting utilities.

Provides:
  - Structured JSON logger
  - Pipeline metrics tracker
  - Snowflake pipeline health queries
  - Slack / email alerting helpers
"""

import json
import logging
import os
import smtplib
import socket
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any, Dict, Optional

import requests


# =============================================================================
# Structured JSON Logger
# =============================================================================
class StructuredLogger:
    """
    Wraps Python logging to always emit JSON-structured log lines.
    Compatible with cloud log aggregators (DataDog, CloudWatch, etc.)
    """

    def __init__(self, name: str, level: int = logging.INFO):
        self._logger   = logging.getLogger(name)
        self._hostname = socket.gethostname()
        self._name     = name
        if not self._logger.handlers:
            handler   = logging.StreamHandler()
            formatter = logging.Formatter("%(message)s")
            handler.setFormatter(formatter)
            self._logger.addHandler(handler)
            self._logger.setLevel(level)

    def _emit(self, level: str, message: str, **kwargs) -> None:
        record = {
            "ts":       datetime.now(timezone.utc).isoformat(),
            "level":    level,
            "logger":   self._name,
            "host":     self._hostname,
            "message":  message,
            **kwargs,
        }
        getattr(self._logger, level.lower())(json.dumps(record))

    def info(self, message: str, **kwargs):    self._emit("INFO",    message, **kwargs)
    def warning(self, message: str, **kwargs): self._emit("WARNING", message, **kwargs)
    def error(self, message: str, **kwargs):   self._emit("ERROR",   message, **kwargs)
    def debug(self, message: str, **kwargs):   self._emit("DEBUG",   message, **kwargs)


logger = StructuredLogger("monitoring_utils")


# =============================================================================
# Pipeline Metrics Tracker
# =============================================================================
class PipelineMetrics:
    """Accumulates and serialises run metrics for logging / XCom / alerting."""

    def __init__(self, run_id: str, dag_id: str = "lakehouse_pipeline"):
        self.run_id    = run_id
        self.dag_id    = dag_id
        self.started   = datetime.now(timezone.utc)
        self._tasks: Dict[str, dict] = {}

    def record_task(self, task_id: str, status: str,
                    rows_processed: int = 0, **extra) -> None:
        self._tasks[task_id] = {
            "status":         status,
            "rows_processed": rows_processed,
            "recorded_at":    datetime.now(timezone.utc).isoformat(),
            **extra,
        }

    def to_dict(self) -> dict:
        elapsed = (datetime.now(timezone.utc) - self.started).total_seconds()
        return {
            "run_id":          self.run_id,
            "dag_id":          self.dag_id,
            "started_at":      self.started.isoformat(),
            "elapsed_seconds": round(elapsed, 2),
            "total_rows":      sum(t.get("rows_processed", 0) for t in self._tasks.values()),
            "task_count":      len(self._tasks),
            "failed_tasks":    [k for k, v in self._tasks.items() if v["status"] == "failed"],
            "tasks":           self._tasks,
        }

    def log_summary(self) -> None:
        summary = self.to_dict()
        status  = "FAILED" if summary["failed_tasks"] else "SUCCESS"
        logger.info(
            f"Pipeline {status}",
            run_id=self.run_id,
            status=status,
            **{k: v for k, v in summary.items() if k != "tasks"},
        )


# =============================================================================
# Snowflake Health Queries
# =============================================================================
HEALTH_QUERIES = {
    "recent_pipe_errors": """
        SELECT
            PIPE_NAME,
            COUNT(*) AS error_count,
            MAX(LAST_ERROR_TIME) AS last_error
        FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
            START_TIME => DATEADD('HOUR', -6, CURRENT_TIMESTAMP())
        ))
        WHERE STATUS = 'Load failed'
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT 10;
    """,
    "pipeline_run_summary": """
        SELECT
            DATE_TRUNC('HOUR', STARTED_AT)  AS run_hour,
            SOURCE_SYSTEM,
            STATUS,
            SUM(RECORDS_LOADED)             AS total_loaded,
            SUM(RECORDS_REJECTED)           AS total_rejected,
            AVG(DURATION_SECONDS)           AS avg_duration_sec,
            COUNT(*)                        AS run_count
        FROM BRONZE.PIPELINE_RUN_LOG
        WHERE STARTED_AT >= DATEADD('DAY', -1, CURRENT_TIMESTAMP())
        GROUP BY 1, 2, 3
        ORDER BY 1 DESC;
    """,
    "silver_dq_summary": """
        SELECT
            DATE_TRUNC('DAY', _SILVER_LOADED_AT) AS load_date,
            COUNT(*)                              AS total_rows,
            SUM(CASE WHEN DQ_PASSED THEN 1 ELSE 0 END) AS dq_passed,
            ROUND(
                SUM(CASE WHEN DQ_PASSED THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2
            )                                     AS pass_rate_pct
        FROM SILVER.HEALTHCARE_TRANSACTIONS
        WHERE _SILVER_LOADED_AT >= DATEADD('DAY', -7, CURRENT_TIMESTAMP())
        GROUP BY 1
        ORDER BY 1 DESC;
    """,
    "gold_freshness": """
        SELECT
            MAX(_GOLD_LOADED_AT)            AS last_load_ts,
            DATEDIFF('MINUTE', MAX(_GOLD_LOADED_AT), CURRENT_TIMESTAMP()) AS minutes_stale,
            COUNT(*)                        AS total_fact_rows
        FROM GOLD.FACT_TRANSACTIONS;
    """,
}


def fetch_health_metrics(conn) -> dict:
    """Run all health queries and return structured results."""
    results = {}
    cursor  = conn.cursor()
    for query_name, sql in HEALTH_QUERIES.items():
        try:
            cursor.execute(sql)
            cols = [desc[0] for desc in cursor.description]
            rows = [dict(zip(cols, row)) for row in cursor.fetchall()]
            results[query_name] = {"status": "ok", "rows": rows}
        except Exception as exc:
            results[query_name] = {"status": "error", "error": str(exc)}
    cursor.close()
    return results


# =============================================================================
# Alerting
# =============================================================================
def send_slack_alert(
    webhook_url: str,
    message: str,
    status: str = "info",
    run_id: str = "",
    extra_fields: Optional[dict] = None,
) -> bool:
    """Post a structured alert to a Slack webhook."""
    emoji   = ":white_check_mark:" if status == "success" else ":red_circle:"
    color   = "#36a64f" if status == "success" else "#FF0000"
    payload = {
        "attachments": [{
            "color":  color,
            "title":  f"{emoji} Lakehouse Pipeline — {status.upper()}",
            "text":   message,
            "fields": [
                {"title": "Run ID", "value": run_id, "short": True},
                {"title": "Time",   "value": datetime.now(timezone.utc).isoformat(), "short": True},
            ] + ([
                {"title": k, "value": str(v), "short": True}
                for k, v in (extra_fields or {}).items()
            ]),
            "footer": "Lakehouse Monitoring",
        }]
    }
    try:
        resp = requests.post(webhook_url, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info("Slack alert sent", status=status)
        return True
    except Exception as exc:
        logger.error("Slack alert failed", error=str(exc))
        return False


def send_email_alert(
    smtp_host: str,
    smtp_port: int,
    sender: str,
    recipients: list,
    subject: str,
    body: str,
) -> bool:
    """Send a pipeline alert email."""
    msg                 = MIMEMultipart("alternative")
    msg["Subject"]      = subject
    msg["From"]         = sender
    msg["To"]           = ", ".join(recipients)
    msg.attach(MIMEText(body, "plain"))
    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.sendmail(sender, recipients, msg.as_string())
        logger.info("Email alert sent", recipients=recipients, subject=subject)
        return True
    except Exception as exc:
        logger.error("Email alert failed", error=str(exc))
        return False
