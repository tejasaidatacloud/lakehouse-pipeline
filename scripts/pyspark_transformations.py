"""
pyspark_transformations.py
==========================
Core PySpark transformation library for the Silver layer.

Responsibilities:
  - Schema enforcement & type casting
  - Null / invalid value handling
  - Deduplication (by surrogate hash key)
  - CDC-style incremental processing
  - Reusable utility functions for all layers

Usage:
  spark-submit scripts/pyspark_transformations.py \
    --source healthcare_transactions \
    --run_id <pipeline_run_id>
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from typing import List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, DecimalType, StringType, StructField,
    StructType, TimestampType,
)
from pyspark.sql.window import Window

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("pyspark_transformations")

# ─── Schema Definitions ───────────────────────────────────────────────────────
HEALTHCARE_BRONZE_SCHEMA = StructType([
    StructField("TRANSACTION_ID",   StringType(),    True),
    StructField("PATIENT_ID",       StringType(),    True),
    StructField("PROVIDER_ID",      StringType(),    True),
    StructField("FACILITY_CODE",    StringType(),    True),
    StructField("TRANSACTION_DATE", StringType(),    True),
    StructField("PROCEDURE_CODE",   StringType(),    True),
    StructField("DIAGNOSIS_CODE",   StringType(),    True),
    StructField("CLAIM_AMOUNT",     StringType(),    True),
    StructField("PAYMENT_STATUS",   StringType(),    True),
    StructField("INSURANCE_TYPE",   StringType(),    True),
    StructField("REGION",           StringType(),    True),
    StructField("_SOURCE_FILE",     StringType(),    True),
    StructField("_INGESTED_AT",     TimestampType(), True),
    StructField("_PIPELINE_RUN_ID", StringType(),    True),
    StructField("_BATCH_ID",        StringType(),    True),
])


# =============================================================================
# Spark Session Factory
# =============================================================================
def get_spark_session(app_name: str = "LakehousePipeline") -> SparkSession:
    """Build a SparkSession configured for Snowflake connectivity."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.default.parallelism", "200")
        .config(
            "spark.jars.packages",
            "net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.4,"
            "net.snowflake:snowflake-jdbc:3.13.30",
        )
        .getOrCreate()
    )


# =============================================================================
# Snowflake Read / Write Helpers
# =============================================================================
def snowflake_options(config: dict) -> dict:
    """Build Snowflake connector options dict from config."""
    return {
        "sfURL":       f"{config['account']}.snowflakecomputing.com",
        "sfUser":      config["user"],
        "sfPassword":  config["password"],
        "sfDatabase":  config["database"],
        "sfWarehouse": config["warehouse"],
        "sfRole":      config.get("role", "SYSADMIN"),
    }


def read_from_snowflake(
    spark: SparkSession,
    sf_opts: dict,
    schema: str,
    table: str,
) -> DataFrame:
    logger.info("Reading from Snowflake: %s.%s", schema, table)
    return (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**sf_opts)
        .option("sfSchema", schema)
        .option("dbtable", table)
        .load()
    )


def write_to_snowflake(
    df: DataFrame,
    sf_opts: dict,
    schema: str,
    table: str,
    mode: str = "append",
) -> None:
    count = df.count()
    logger.info("Writing %d rows → Snowflake: %s.%s (mode=%s)", count, schema, table, mode)
    (
        df.write
        .format("net.snowflake.spark.snowflake")
        .options(**sf_opts)
        .option("sfSchema", schema)
        .option("dbtable", table)
        .mode(mode)
        .save()
    )


# =============================================================================
# Transformation Utilities
# =============================================================================
def add_record_hash(df: DataFrame, cols: List[str]) -> DataFrame:
    """Compute SHA-256 hash of specified columns for deduplication / CDC."""
    concat_expr = F.concat_ws(
        "|",
        *[F.coalesce(F.col(c).cast(StringType()), F.lit("")) for c in cols],
    )
    return df.withColumn("_RECORD_HASH", F.sha2(concat_expr, 256))


def standardise_strings(df: DataFrame, cols: List[str]) -> DataFrame:
    """TRIM + UPPER all specified string columns."""
    for col in cols:
        df = df.withColumn(col, F.upper(F.trim(F.col(col))))
    return df


def handle_nulls(df: DataFrame, null_values: List[str] = None) -> DataFrame:
    """Replace common null-sentinel strings with actual SQL NULLs."""
    sentinels = null_values or ["NULL", "null", "N/A", "NA", "", "\\N", "NONE"]
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(
                field.name,
                F.when(F.col(field.name).isin(sentinels), F.lit(None))
                 .otherwise(F.col(field.name)),
            )
    return df


def deduplicate(
    df: DataFrame,
    natural_key_cols: List[str],
    order_col: str = "_INGESTED_AT",
) -> DataFrame:
    """Keep most-recent record per natural key using row_number window."""
    window = Window.partitionBy(*natural_key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_row_num", F.row_number().over(window))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )


def apply_dq_flags(df: DataFrame, rules: dict) -> DataFrame:
    """
    Apply data quality rules and add DQ_PASSED / DQ_FAIL_REASON columns.

    Parameters
    ----------
    rules : dict
        Mapping of rule_name (str) → Spark Column expression (True = pass).
    """
    fail_cols = [
        F.when(~condition, F.lit(rule_name)).otherwise(F.lit(None))
        for rule_name, condition in rules.items()
    ]
    df = df.withColumn(
        "DQ_FAIL_REASON",
        F.concat_ws("; ", *fail_cols),
    )
    df = df.withColumn(
        "DQ_PASSED",
        F.when(
            F.col("DQ_FAIL_REASON").isNull() | (F.col("DQ_FAIL_REASON") == ""),
            F.lit(True),
        ).otherwise(F.lit(False)),
    )
    return df


# =============================================================================
# Healthcare Transactions — Silver Transform
# =============================================================================
def transform_healthcare_bronze_to_silver(
    df_bronze: DataFrame,
    pipeline_run_id: str,
) -> DataFrame:
    """
    Full Bronze → Silver transformation for healthcare transactions.
    Returns a DataFrame matching the SILVER.HEALTHCARE_TRANSACTIONS schema.
    """
    logger.info("Starting healthcare transformation | rows=%d", df_bronze.count())

    # 1. Handle null sentinels
    df = handle_nulls(df_bronze)

    # 2. Standardise categorical strings
    df = standardise_strings(df, ["PAYMENT_STATUS", "INSURANCE_TYPE", "REGION"])

    # 3. Type casts (raw strings → typed)
    df = (
        df.withColumn(
            "TRANSACTION_DATE",
            F.to_date(F.col("TRANSACTION_DATE"), "yyyy-MM-dd"),
        )
        .withColumn(
            "CLAIM_AMOUNT",
            F.col("CLAIM_AMOUNT").cast(DecimalType(18, 2)),
        )
    )

    # 4. Data Quality validation
    dq_rules = {
        "null_transaction_id":  F.col("TRANSACTION_ID").isNotNull(),
        "null_patient_id":      F.col("PATIENT_ID").isNotNull(),
        "invalid_date":         F.col("TRANSACTION_DATE").isNotNull(),
        "negative_amount": (
            F.col("CLAIM_AMOUNT").isNull() | (F.col("CLAIM_AMOUNT") >= 0)
        ),
        "valid_payment_status": F.col("PAYMENT_STATUS").isin(
            ["PAID", "PENDING", "APPROVED", "REJECTED", "PARTIAL"]
        ),
    }
    df = apply_dq_flags(df, dq_rules)

    # 5. Record hash for dedup + CDC change detection
    df = add_record_hash(
        df,
        ["TRANSACTION_ID", "PATIENT_ID", "CLAIM_AMOUNT", "PAYMENT_STATUS"],
    )

    # 6. Deduplication — keep latest per TRANSACTION_ID
    df = deduplicate(
        df,
        natural_key_cols=["TRANSACTION_ID"],
        order_col="_INGESTED_AT",
    )

    # 7. Add pipeline metadata
    load_ts = datetime.now(timezone.utc)
    df = (
        df.withColumn("_BRONZE_INGESTED_AT", F.col("_INGESTED_AT"))
          .withColumn("_SILVER_LOADED_AT",   F.lit(load_ts).cast(TimestampType()))
          .withColumn("_PIPELINE_RUN_ID",    F.lit(pipeline_run_id))
    )

    # 8. Select final Silver columns
    silver_cols = [
        "TRANSACTION_ID", "PATIENT_ID", "PROVIDER_ID", "FACILITY_CODE",
        "TRANSACTION_DATE", "PROCEDURE_CODE", "DIAGNOSIS_CODE",
        "CLAIM_AMOUNT", "PAYMENT_STATUS", "INSURANCE_TYPE", "REGION",
        "DQ_PASSED", "DQ_FAIL_REASON", "_RECORD_HASH",
        "_SOURCE_FILE", "_BRONZE_INGESTED_AT", "_SILVER_LOADED_AT",
        "_PIPELINE_RUN_ID",
    ]
    df_silver = df.select(*silver_cols)

    passed = df_silver.filter(F.col("DQ_PASSED") == True).count()   # noqa: E712
    failed = df_silver.filter(F.col("DQ_PASSED") == False).count()  # noqa: E712
    logger.info("DQ summary — passed=%d, failed=%d", passed, failed)

    return df_silver


# =============================================================================
# CLI Entry Point
# =============================================================================
def main() -> None:
    parser = argparse.ArgumentParser(description="PySpark Silver Layer Transformer")
    parser.add_argument(
        "--source", required=True,
        choices=["healthcare_transactions", "financial_events", "patients"],
        help="Source table to transform",
    )
    parser.add_argument("--run_id",  required=True, help="Pipeline run identifier")
    parser.add_argument("--config",  default="config/config.yaml")
    args = parser.parse_args()

    import yaml

    with open(args.config) as fh:
        cfg = yaml.safe_load(fh)

    # Resolve ${ENV_VAR} placeholders
    sf_cfg = cfg["snowflake"]
    for key, val in sf_cfg.items():
        if isinstance(val, str) and val.startswith("${") and val.endswith("}"):
            sf_cfg[key] = os.environ.get(val[2:-1], val)

    spark   = get_spark_session(app_name=f"Lakehouse-{args.source}-{args.run_id}")
    sf_opts = snowflake_options(sf_cfg)

    try:
        if args.source == "healthcare_transactions":
            df_bronze = read_from_snowflake(
                spark, sf_opts, "BRONZE", "RAW_HEALTHCARE_TRANSACTIONS"
            )
            df_silver = transform_healthcare_bronze_to_silver(df_bronze, args.run_id)
            write_to_snowflake(df_silver, sf_opts, "SILVER", "HEALTHCARE_TRANSACTIONS")

        logger.info("Transformation complete | source=%s run_id=%s", args.source, args.run_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
