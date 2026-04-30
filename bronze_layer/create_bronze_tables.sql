-- =============================================================================
-- BRONZE LAYER — Raw Ingestion Tables
-- Purpose : Exact replica of source data, append-only, no transformations.
--           Every record is stamped with ingestion metadata for lineage.
-- Schema  : LAKEHOUSE_DB.BRONZE
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA BRONZE;

-- ─── Warehouse & Role Setup ───────────────────────────────────────────────────
USE WAREHOUSE LAKEHOUSE_WH;
USE ROLE SYSADMIN;

-- =============================================================================
-- TABLE: BRONZE.RAW_HEALTHCARE_TRANSACTIONS
-- Source: CSV files from S3 / ADF batch load
-- =============================================================================
CREATE TABLE IF NOT EXISTS BRONZE.RAW_HEALTHCARE_TRANSACTIONS (
    -- Source Columns (raw, untyped where needed)
    TRANSACTION_ID          VARCHAR(100),
    PATIENT_ID              VARCHAR(100),
    PROVIDER_ID             VARCHAR(100),
    FACILITY_CODE           VARCHAR(50),
    TRANSACTION_DATE        VARCHAR(50),        -- raw string, typed in Silver
    PROCEDURE_CODE          VARCHAR(50),
    DIAGNOSIS_CODE          VARCHAR(50),
    CLAIM_AMOUNT            VARCHAR(50),        -- raw string, cast in Silver
    PAYMENT_STATUS          VARCHAR(50),
    INSURANCE_TYPE          VARCHAR(100),
    REGION                  VARCHAR(100),
    RAW_PAYLOAD             VARIANT,            -- full JSON payload for audit

    -- Ingestion Metadata
    _SOURCE_FILE            VARCHAR(500),
    _INGESTED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _BATCH_ID               VARCHAR(100),
    _RECORD_HASH            VARCHAR(64)         -- SHA2 of all source cols for dedup
)
COMMENT = 'Raw healthcare transaction records. Append-only. No transforms applied.'
DATA_RETENTION_TIME_IN_DAYS = 7;

-- =============================================================================
-- TABLE: BRONZE.RAW_FINANCIAL_EVENTS
-- Source: JSON files from S3 / ADF batch load
-- =============================================================================
CREATE TABLE IF NOT EXISTS BRONZE.RAW_FINANCIAL_EVENTS (
    EVENT_ID                VARCHAR(100),
    CUSTOMER_ID             VARCHAR(100),
    ACCOUNT_NUMBER          VARCHAR(100),
    EVENT_TYPE              VARCHAR(100),       -- DEPOSIT / WITHDRAWAL / TRANSFER
    EVENT_TIMESTAMP         VARCHAR(50),
    AMOUNT                  VARCHAR(50),
    CURRENCY                VARCHAR(10),
    CHANNEL                 VARCHAR(50),
    MERCHANT_CODE           VARCHAR(100),
    STATUS                  VARCHAR(50),
    RAW_JSON                VARIANT,

    -- Ingestion Metadata
    _SOURCE_FILE            VARCHAR(500),
    _INGESTED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _BATCH_ID               VARCHAR(100),
    _RECORD_HASH            VARCHAR(64)
)
COMMENT = 'Raw financial event records from JSON source files.'
DATA_RETENTION_TIME_IN_DAYS = 7;

-- =============================================================================
-- TABLE: BRONZE.RAW_PATIENT_API
-- Source: REST API (paginated)
-- =============================================================================
CREATE TABLE IF NOT EXISTS BRONZE.RAW_PATIENT_API (
    PATIENT_ID              VARCHAR(100),
    FIRST_NAME              VARCHAR(200),
    LAST_NAME               VARCHAR(200),
    DATE_OF_BIRTH           VARCHAR(50),
    GENDER                  VARCHAR(20),
    ADDRESS_LINE1           VARCHAR(500),
    ADDRESS_LINE2           VARCHAR(500),
    CITY                    VARCHAR(200),
    STATE                   VARCHAR(100),
    ZIP_CODE                VARCHAR(20),
    PHONE                   VARCHAR(50),
    EMAIL                   VARCHAR(300),
    INSURANCE_ID            VARCHAR(100),
    REGISTRATION_DATE       VARCHAR(50),
    STATUS                  VARCHAR(50),
    RAW_PAYLOAD             VARIANT,

    -- Ingestion Metadata
    _SOURCE_FILE            VARCHAR(500),
    _API_PAGE               INTEGER,
    _INGESTED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _RECORD_HASH            VARCHAR(64)
)
COMMENT = 'Raw patient records from REST API ingestion.'
DATA_RETENTION_TIME_IN_DAYS = 7;

-- =============================================================================
-- TABLE: BRONZE.PIPELINE_RUN_LOG
-- Purpose: Track each pipeline execution for lineage & audit
-- =============================================================================
CREATE TABLE IF NOT EXISTS BRONZE.PIPELINE_RUN_LOG (
    RUN_ID                  VARCHAR(100)        NOT NULL,
    DAG_ID                  VARCHAR(200),
    TASK_ID                 VARCHAR(200),
    SOURCE_SYSTEM           VARCHAR(200),
    TARGET_TABLE            VARCHAR(200),
    STATUS                  VARCHAR(50),        -- STARTED / COMPLETED / FAILED
    RECORDS_READ            BIGINT,
    RECORDS_LOADED          BIGINT,
    RECORDS_REJECTED        BIGINT,
    ERROR_MESSAGE           VARCHAR(4000),
    STARTED_AT              TIMESTAMP_NTZ,
    COMPLETED_AT            TIMESTAMP_NTZ,
    DURATION_SECONDS        NUMBER(10,2),
    PIPELINE_RUN_ID         VARCHAR(100),
    CREATED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Pipeline execution audit log. Written by Airflow tasks.'
DATA_RETENTION_TIME_IN_DAYS = 90;

-- ─── Snowflake Streams (for CDC into Silver) ──────────────────────────────────
CREATE STREAM IF NOT EXISTS BRONZE.STR_HEALTHCARE_TRANSACTIONS
    ON TABLE BRONZE.RAW_HEALTHCARE_TRANSACTIONS
    APPEND_ONLY = TRUE
    COMMENT = 'CDC stream for healthcare transactions Bronze → Silver';

CREATE STREAM IF NOT EXISTS BRONZE.STR_FINANCIAL_EVENTS
    ON TABLE BRONZE.RAW_FINANCIAL_EVENTS
    APPEND_ONLY = TRUE
    COMMENT = 'CDC stream for financial events Bronze → Silver';

CREATE STREAM IF NOT EXISTS BRONZE.STR_PATIENT_API
    ON TABLE BRONZE.RAW_PATIENT_API
    APPEND_ONLY = FALSE    -- capture updates for SCD processing
    COMMENT = 'CDC stream for patient records Bronze → Silver (captures updates)';

-- ─── Grants ───────────────────────────────────────────────────────────────────
GRANT USAGE   ON SCHEMA BRONZE TO ROLE TRANSFORMER_ROLE;
GRANT SELECT  ON ALL TABLES IN SCHEMA BRONZE TO ROLE TRANSFORMER_ROLE;
GRANT INSERT  ON ALL TABLES IN SCHEMA BRONZE TO ROLE LOADER_ROLE;
GRANT SELECT  ON ALL STREAMS IN SCHEMA BRONZE TO ROLE TRANSFORMER_ROLE;
