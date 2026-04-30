"""
load_bronze.py
==============
Bronze layer loader — triggered by ADF pipeline completion or Airflow task.

Responsibilities:
  - COPY data from Snowflake external stage into Bronze tables
  - Log run metadata to BRONZE.PIPELINE_RUN_LOG
  - Surface metrics back to caller (for Airflow XCom)
"""

import argparse
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import snowflake.connector
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("load_bronze")


# =============================================================================
# Snowflake Connection
# =============================================================================
def get_snowflake_connection(sf_cfg: dict):
    """Return a Snowflake connector connection object."""
    return snowflake.connector.connect(
        account=sf_cfg["account"],
        user=sf_cfg["user"],
        password=sf_cfg["password"],
        database=sf_cfg["database"],
        warehouse=sf_cfg["warehouse"],
        role=sf_cfg.get("role", "SYSADMIN"),
        session_parameters={"QUERY_TAG": "bronze_loader"},
    )


# =============================================================================
# COPY INTO Executor
# =============================================================================
def copy_into_bronze(
    conn,
    target_table: str,
    stage_name: str,
    file_format: str,
    run_id: str,
    pattern: str = ".*",
) -> dict:
    """
    Execute COPY INTO for a specific Bronze table.
    Returns a dict with rows_loaded / rows_rejected / errors.
    """
    sql = f"""
        COPY INTO BRONZE.{target_table}
        FROM @BRONZE.{stage_name}
        FILE_FORMAT = (FORMAT_NAME = BRONZE.{file_format})
        PATTERN     = '{pattern}'
        ON_ERROR    = CONTINUE
        PURGE       = FALSE
        FORCE       = FALSE;
    """
    logger.info("Executing COPY INTO BRONZE.%s from @%s", target_table, stage_name)

    start = datetime.now(timezone.utc)
    cursor = conn.cursor()
    cursor.execute(sql)
    rows = cursor.fetchall()
    cursor.close()
    end   = datetime.now(timezone.utc)

    # Parse COPY INTO result set
    rows_loaded   = sum(int(r[3]) for r in rows if r[3] is not None)
    rows_rejected = sum(int(r[4]) for r in rows if r[4] is not None)

    metrics = {
        "target_table":    target_table,
        "stage":           stage_name,
        "rows_loaded":     rows_loaded,
        "rows_rejected":   rows_rejected,
        "files_processed": len(rows),
        "duration_sec":    (end - start).total_seconds(),
        "run_id":          run_id,
        "status":          "completed",
    }
    logger.info("COPY complete: %s", json.dumps(metrics))
    return metrics


# =============================================================================
# Run Log Writer
# =============================================================================
def log_run(conn, metrics: dict, source_system: str) -> None:
    """Insert a record into BRONZE.PIPELINE_RUN_LOG."""
    sql = """
        INSERT INTO BRONZE.PIPELINE_RUN_LOG
            (RUN_ID, DAG_ID, TASK_ID, SOURCE_SYSTEM, TARGET_TABLE,
             STATUS, RECORDS_READ, RECORDS_LOADED, RECORDS_REJECTED,
             STARTED_AT, COMPLETED_AT, PIPELINE_RUN_ID)
        VALUES
            (%(run_id)s, %(dag_id)s, %(task_id)s, %(source)s, %(table)s,
             %(status)s, %(read)s, %(loaded)s, %(rejected)s,
             %(started)s, %(completed)s, %(pipeline_run_id)s)
    """
    cursor = conn.cursor()
    cursor.execute(sql, {
        "run_id":           str(uuid.uuid4()),
        "dag_id":           metrics.get("dag_id", "bronze_loader"),
        "task_id":          f"copy_{metrics['target_table'].lower()}",
        "source":           source_system,
        "table":            f"BRONZE.{metrics['target_table']}",
        "status":           metrics.get("status", "completed"),
        "read":             metrics.get("rows_loaded", 0) + metrics.get("rows_rejected", 0),
        "loaded":           metrics.get("rows_loaded", 0),
        "rejected":         metrics.get("rows_rejected", 0),
        "started":          datetime.now(timezone.utc),
        "completed":        datetime.now(timezone.utc),
        "pipeline_run_id":  metrics.get("run_id"),
    })
    cursor.close()
    conn.commit()


# =============================================================================
# Main
# =============================================================================
COPY_JOBS = [
    {
        "source_system": "healthcare_csv",
        "target_table":  "RAW_HEALTHCARE_TRANSACTIONS",
        "stage":         "STG_HEALTHCARE",
        "file_format":   "FF_CSV",
        "pattern":       ".*\\.csv(\\.gz)?",
    },
    {
        "source_system": "financial_json",
        "target_table":  "RAW_FINANCIAL_EVENTS",
        "stage":         "STG_FINANCIAL",
        "file_format":   "FF_JSON",
        "pattern":       ".*\\.json(\\.gz)?",
    },
    {
        "source_system": "patient_api",
        "target_table":  "RAW_PATIENT_API",
        "stage":         "STG_PATIENT_API",
        "file_format":   "FF_JSON",
        "pattern":       ".*\\.jsonl(\\.gz)?",
    },
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze Layer Loader")
    parser.add_argument("--config",       default="config/config.yaml")
    parser.add_argument("--run_id",       default=str(uuid.uuid4()))
    parser.add_argument("--source",       default="all",
                        help="Source to load: all | healthcare_csv | financial_json | patient_api")
    args = parser.parse_args()

    with open(args.config) as fh:
        cfg = yaml.safe_load(fh)

    sf_cfg = cfg["snowflake"]
    for k, v in sf_cfg.items():
        if isinstance(v, str) and v.startswith("${") and v.endswith("}"):
            sf_cfg[k] = os.environ.get(v[2:-1], v)

    conn    = get_snowflake_connection(sf_cfg)
    results = []

    jobs = COPY_JOBS if args.source == "all" else [
        j for j in COPY_JOBS if j["source_system"] == args.source
    ]

    for job in jobs:
        try:
            metrics = copy_into_bronze(
                conn=conn,
                target_table=job["target_table"],
                stage_name=job["stage"],
                file_format=job["file_format"],
                run_id=args.run_id,
                pattern=job["pattern"],
            )
            log_run(conn, metrics, source_system=job["source_system"])
            results.append(metrics)
        except Exception as exc:
            logger.error("COPY failed for %s: %s", job["target_table"], exc, exc_info=True)
            results.append({
                "target_table": job["target_table"],
                "status":       "failed",
                "error":        str(exc),
                "run_id":       args.run_id,
            })

    conn.close()

    summary = {
        "run_id":       args.run_id,
        "jobs":         len(results),
        "total_loaded": sum(r.get("rows_loaded", 0) for r in results),
        "results":      results,
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
