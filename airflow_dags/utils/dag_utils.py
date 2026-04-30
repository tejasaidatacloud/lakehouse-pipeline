"""
dag_utils.py
============
Shared utility functions for all Lakehouse Airflow DAGs.
"""

import json
import logging
from datetime import datetime, timezone
from typing import Any, Optional

logger = logging.getLogger("dag_utils")


def get_run_id(context: dict) -> str:
    """Pull pipeline_run_id from XCom (set by generate_run_id task)."""
    return context["task_instance"].xcom_pull(
        task_ids="generate_run_id", key="pipeline_run_id"
    )


def push_metrics(context: dict, key: str, value: Any) -> None:
    """Push metrics dict to XCom for downstream tasks."""
    context["task_instance"].xcom_push(key=key, value=value)


def log_task_start(task_id: str, run_id: str, **extra) -> None:
    logger.info(
        json.dumps({"event": "task_start", "task_id": task_id,
                    "run_id": run_id, "ts": datetime.now(timezone.utc).isoformat(),
                    **extra})
    )


def log_task_end(task_id: str, run_id: str, status: str = "success", **extra) -> None:
    logger.info(
        json.dumps({"event": "task_end", "task_id": task_id, "status": status,
                    "run_id": run_id, "ts": datetime.now(timezone.utc).isoformat(),
                    **extra})
    )


def handle_task_failure(context: dict) -> None:
    """Callback invoked by Airflow on task failure — logs structured error."""
    exception  = context.get("exception")
    task_id    = context["task_instance"].task_id
    dag_id     = context["dag"].dag_id
    logger.error(
        json.dumps({
            "event":     "task_failure",
            "dag_id":    dag_id,
            "task_id":   task_id,
            "exception": str(exception),
            "ts":        datetime.now(timezone.utc).isoformat(),
        })
    )
