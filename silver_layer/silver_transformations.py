"""
silver_transformations.py
=========================
Orchestrates the Bronze → Silver transformation layer by calling
PySpark transform functions and writing results to Snowflake Silver.

This module is the entry point invoked by the Airflow DAG task
`transform_silver`. For the heavy-lifting PySpark logic, see
scripts/pyspark_transformations.py.
"""

import argparse
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import snowflake.connector
import yaml

logger = logging.getLogger("silver_transformations")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)


def get_snowflake_conn(sf_cfg: dict):
    return snowflake.connector.connect(
        account=sf_cfg["account"],
        user=sf_cfg["user"],
        password=sf_cfg["password"],
        database=sf_cfg["database"],
        warehouse=sf_cfg["warehouse"],
        role=sf_cfg.get("role", "SYSADMIN"),
    )


def run_cdc_merge(conn, source: str, run_id: str) -> dict:
    """
    Trigger the appropriate Snowflake stored procedure for CDC merge.
    Returns execution metrics.
    """
    procedure_map = {
        "healthcare_transactions": "CALL SILVER.SP_MERGE_HEALTHCARE_TRANSACTIONS()",
        "financial_events":        "CALL SILVER.SP_MERGE_FINANCIAL_EVENTS()",
    }
    if source not in procedure_map:
        raise ValueError(f"Unknown source for CDC merge: {source}")

    sql    = procedure_map[source]
    start  = datetime.now(timezone.utc)
    cursor = conn.cursor()
    cursor.execute(sql)
    result = cursor.fetchone()
    cursor.close()
    elapsed = (datetime.now(timezone.utc) - start).total_seconds()

    logger.info("CDC merge for %s completed in %.1fs: %s", source, elapsed, result)
    return {
        "source":       source,
        "procedure":    sql,
        "result":       str(result),
        "duration_sec": elapsed,
        "run_id":       run_id,
        "status":       "success",
    }


def run_scd2_patient(conn, run_id: str) -> dict:
    """Call the Gold SCD Type 2 stored procedure for DIM_PATIENT."""
    start  = datetime.now(timezone.utc)
    cursor = conn.cursor()
    cursor.execute(f"CALL GOLD.SP_SCD2_PATIENT('{run_id}')")
    result = cursor.fetchone()
    cursor.close()
    elapsed = (datetime.now(timezone.utc) - start).total_seconds()
    logger.info("SCD2 patient completed in %.1fs: %s", elapsed, result)
    return {"scd2_patient": str(result), "duration_sec": elapsed, "run_id": run_id}


def main() -> None:
    parser = argparse.ArgumentParser(description="Silver Transformation Orchestrator")
    parser.add_argument("--config",  default="config/config.yaml")
    parser.add_argument("--run_id",  default=str(uuid.uuid4()))
    parser.add_argument(
        "--step",
        choices=["cdc_healthcare", "cdc_financial", "scd2_patient", "all"],
        default="all",
    )
    args = parser.parse_args()

    with open(args.config) as fh:
        cfg = yaml.safe_load(fh)

    sf_cfg = cfg["snowflake"]
    for k, v in sf_cfg.items():
        if isinstance(v, str) and v.startswith("${") and v.endswith("}"):
            sf_cfg[k] = os.environ.get(v[2:-1], v)

    conn    = get_snowflake_conn(sf_cfg)
    results = []

    try:
        if args.step in ("cdc_healthcare", "all"):
            results.append(run_cdc_merge(conn, "healthcare_transactions", args.run_id))
        if args.step in ("cdc_financial", "all"):
            results.append(run_cdc_merge(conn, "financial_events", args.run_id))
        if args.step in ("scd2_patient", "all"):
            results.append(run_scd2_patient(conn, args.run_id))
    finally:
        conn.close()

    summary = {"run_id": args.run_id, "steps": results}
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
