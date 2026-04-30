"""
quality_checks.py
=================
Data quality validation framework for the Lakehouse pipeline.

Executes per-layer validation rules defined in validation_rules.json
against live Snowflake data and returns a scored result dict.

Used by Airflow BranchPythonOperator to gate layer progression.
"""

import json
import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import snowflake.connector
import yaml

logger = logging.getLogger("quality_checks")


# =============================================================================
# Rule Executors
# =============================================================================
class RuleExecutor:
    """Executes a single DQ rule against Snowflake and returns pass/fail."""

    def __init__(self, conn, schema: str, table: str):
        self.conn   = conn
        self.schema = schema
        self.table  = table
        self._fqn   = f"{schema}.{table}"

    def _execute(self, sql: str) -> Any:
        cursor = self.conn.cursor()
        try:
            cursor.execute(sql)
            return cursor.fetchone()[0]
        finally:
            cursor.close()

    def check_not_null(self, column: str) -> dict:
        sql   = f"SELECT COUNT(*) FROM {self._fqn} WHERE {column} IS NULL"
        nulls = self._execute(sql)
        total = self._execute(f"SELECT COUNT(*) FROM {self._fqn}")
        passed = int(nulls) == 0
        return {
            "passed":        passed,
            "null_count":    int(nulls),
            "total_rows":    int(total),
            "null_rate":     round(int(nulls) / max(int(total), 1), 4),
        }

    def check_unique(self, column: str) -> dict:
        sql = f"""
            SELECT COUNT(*) - COUNT(DISTINCT {column})
            FROM {self._fqn}
        """
        dupes = self._execute(sql)
        passed = int(dupes) == 0
        return {"passed": passed, "duplicate_count": int(dupes)}

    def check_regex(self, column: str, pattern: str) -> dict:
        sql = f"""
            SELECT COUNT(*)
            FROM {self._fqn}
            WHERE {column} IS NOT NULL
              AND NOT REGEXP_LIKE({column}, '{pattern}')
        """
        violations = self._execute(sql)
        return {"passed": int(violations) == 0, "violation_count": int(violations)}

    def check_accepted_values(self, column: str, values: List[str]) -> dict:
        vals_sql = ", ".join(f"'{v}'" for v in values)
        sql = f"""
            SELECT COUNT(*) FROM {self._fqn}
            WHERE {column} IS NOT NULL
              AND {column} NOT IN ({vals_sql})
        """
        violations = self._execute(sql)
        return {"passed": int(violations) == 0, "violation_count": int(violations)}

    def check_range(self, column: str,
                    min_value: Optional[float] = None,
                    max_value: Optional[float] = None) -> dict:
        conditions = []
        if min_value is not None:
            conditions.append(f"{column} < {min_value}")
        if max_value is not None:
            conditions.append(f"{column} > {max_value}")
        if not conditions:
            return {"passed": True}
        where_clause = " OR ".join(conditions)
        sql = f"SELECT COUNT(*) FROM {self._fqn} WHERE {where_clause}"
        violations = self._execute(sql)
        return {"passed": int(violations) == 0, "violation_count": int(violations)}

    def check_date_range(self, column: str,
                         min_date: str = None,
                         max_date: str = None) -> dict:
        max_d = datetime.now(timezone.utc).strftime("%Y-%m-%d") if max_date == "today" else max_date
        conditions = []
        if min_date:
            conditions.append(f"{column} < '{min_date}'::DATE")
        if max_d:
            conditions.append(f"{column} > '{max_d}'::DATE")
        if not conditions:
            return {"passed": True}
        sql = f"SELECT COUNT(*) FROM {self._fqn} WHERE {' OR '.join(conditions)}"
        violations = self._execute(sql)
        return {"passed": int(violations) == 0, "violation_count": int(violations)}

    def check_row_count(self, min_rows: int = 0) -> dict:
        count = self._execute(f"SELECT COUNT(*) FROM {self._fqn}")
        passed = int(count) >= min_rows
        return {"passed": passed, "row_count": int(count), "min_required": min_rows}


# =============================================================================
# Main Validation Runner
# =============================================================================
def run_quality_checks(
    layer: str,
    run_id: str,
    config_path: str = "config/config.yaml",
    rules_path:  str = "data_quality/validation_rules.json",
) -> dict:
    """
    Execute all validation rules for a given layer.

    Returns
    -------
    dict with keys:
        layer, run_id, overall_score, tables, passed, failed, errors
    """
    with open(config_path) as fh:
        cfg = yaml.safe_load(fh)
    with open(rules_path) as fh:
        all_rules: dict = json.load(fh)

    sf_cfg = cfg["snowflake"]
    for k, v in sf_cfg.items():
        if isinstance(v, str) and v.startswith("${") and v.endswith("}"):
            sf_cfg[k] = os.environ.get(v[2:-1], v)

    conn = snowflake.connector.connect(
        account=sf_cfg["account"],
        user=sf_cfg["user"],
        password=sf_cfg["password"],
        database=sf_cfg["database"],
        warehouse=sf_cfg["warehouse"],
        role=sf_cfg.get("role", "SYSADMIN"),
    )

    layer_rules = all_rules["layers"].get(layer, {})
    tables      = layer_rules.get("tables", {})
    thresholds  = layer_rules.get("thresholds", {})
    schema      = layer.upper()

    total_checks  = 0
    passed_checks = 0
    results_by_table: Dict[str, list] = {}

    for table_name, table_def in tables.items():
        executor     = RuleExecutor(conn, schema=schema, table=table_name)
        table_results = []

        for rule in table_def.get("rules", []):
            rule_id   = rule["rule_id"]
            rule_type = rule["type"]
            severity  = rule.get("severity", "error")
            result    = {}

            try:
                if rule_type == "not_null":
                    result = executor.check_not_null(rule["column"])
                elif rule_type == "unique":
                    result = executor.check_unique(rule["column"])
                elif rule_type == "regex":
                    result = executor.check_regex(rule["column"], rule["pattern"])
                elif rule_type == "accepted_values":
                    result = executor.check_accepted_values(rule["column"], rule["values"])
                elif rule_type == "range":
                    result = executor.check_range(
                        rule["column"],
                        min_value=rule.get("min_value"),
                        max_value=rule.get("max_value"),
                    )
                elif rule_type == "date_range":
                    result = executor.check_date_range(
                        rule["column"],
                        min_date=rule.get("min_date"),
                        max_date=rule.get("max_date"),
                    )
                elif rule_type == "row_count":
                    result = executor.check_row_count(min_rows=rule.get("min_rows", 0))
                else:
                    result = {"passed": True, "skipped": True, "reason": f"Unknown rule type: {rule_type}"}

            except Exception as exc:
                logger.error("Rule %s failed with exception: %s", rule_id, exc)
                result = {"passed": False, "error": str(exc)}

            total_checks  += 1
            if result.get("passed"):
                passed_checks += 1
            else:
                level = logging.ERROR if severity == "critical" else logging.WARNING
                logger.log(level, "DQ FAIL [%s] rule=%s | %s", severity, rule_id, result)

            table_results.append({
                "rule_id":   rule_id,
                "rule_name": rule.get("name"),
                "severity":  severity,
                "type":      rule_type,
                **result,
            })

        results_by_table[table_name] = table_results

    conn.close()

    overall_score = round(passed_checks / max(total_checks, 1), 4)
    threshold_met = overall_score >= thresholds.get("overall_pass_rate", 0.95)

    summary = {
        "layer":          layer,
        "run_id":         run_id,
        "checked_at":     datetime.now(timezone.utc).isoformat(),
        "overall_score":  overall_score,
        "total_checks":   total_checks,
        "passed_checks":  passed_checks,
        "failed_checks":  total_checks - passed_checks,
        "threshold":      thresholds.get("overall_pass_rate", 0.95),
        "threshold_met":  threshold_met,
        "tables":         results_by_table,
    }

    if threshold_met:
        logger.info("DQ PASS layer=%s score=%.3f", layer, overall_score)
    else:
        logger.error("DQ FAIL layer=%s score=%.3f < threshold=%.3f",
                     layer, overall_score, thresholds.get("overall_pass_rate", 0.95))

    return summary


# =============================================================================
# CLI
# =============================================================================
if __name__ == "__main__":
    import argparse
    import uuid

    parser = argparse.ArgumentParser(description="Run Data Quality Checks")
    parser.add_argument("--layer",  required=True, choices=["bronze", "silver", "gold"])
    parser.add_argument("--run_id", default=str(uuid.uuid4()))
    parser.add_argument("--config", default="config/config.yaml")
    parser.add_argument("--rules",  default="data_quality/validation_rules.json")
    args = parser.parse_args()

    result = run_quality_checks(
        layer=args.layer,
        run_id=args.run_id,
        config_path=args.config,
        rules_path=args.rules,
    )
    print(json.dumps(result, indent=2))
