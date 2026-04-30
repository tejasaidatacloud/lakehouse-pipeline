-- =============================================================================
-- SILVER LAYER — Cleansed & Standardised Tables
-- Purpose : Typed, deduplicated, CDC-merged data. Business rules applied.
-- Schema  : LAKEHOUSE_DB.SILVER
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA SILVER;
USE WAREHOUSE LAKEHOUSE_WH;

-- =============================================================================
-- TABLE: SILVER.HEALTHCARE_TRANSACTIONS
-- =============================================================================
CREATE TABLE IF NOT EXISTS SILVER.HEALTHCARE_TRANSACTIONS (
    TRANSACTION_SK          NUMBER AUTOINCREMENT PRIMARY KEY,  -- surrogate key
    TRANSACTION_ID          VARCHAR(100)        NOT NULL,
    PATIENT_ID              VARCHAR(100)        NOT NULL,
    PROVIDER_ID             VARCHAR(100),
    FACILITY_CODE           VARCHAR(50),
    TRANSACTION_DATE        DATE                NOT NULL,
    PROCEDURE_CODE          VARCHAR(50),
    DIAGNOSIS_CODE          VARCHAR(50),
    CLAIM_AMOUNT            NUMBER(18,2),
    PAYMENT_STATUS          VARCHAR(50),
    INSURANCE_TYPE          VARCHAR(100),
    REGION                  VARCHAR(100),

    -- Data Quality Flags
    DQ_PASSED               BOOLEAN DEFAULT TRUE,
    DQ_FAIL_REASON          VARCHAR(1000),

    -- Lineage
    _SOURCE_FILE            VARCHAR(500),
    _BRONZE_INGESTED_AT     TIMESTAMP_NTZ,
    _SILVER_LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _RECORD_HASH            VARCHAR(64)         NOT NULL,

    CONSTRAINT UQ_TRANSACTION UNIQUE (TRANSACTION_ID)
)
CLUSTER BY (TRANSACTION_DATE, REGION)
COMMENT = 'Cleansed and deduplicated healthcare transactions. Incrementally updated via CDC.';

-- =============================================================================
-- TABLE: SILVER.FINANCIAL_EVENTS
-- =============================================================================
CREATE TABLE IF NOT EXISTS SILVER.FINANCIAL_EVENTS (
    EVENT_SK                NUMBER AUTOINCREMENT PRIMARY KEY,
    EVENT_ID                VARCHAR(100)        NOT NULL,
    CUSTOMER_ID             VARCHAR(100)        NOT NULL,
    ACCOUNT_NUMBER          VARCHAR(100),
    EVENT_TYPE              VARCHAR(100),
    EVENT_TIMESTAMP         TIMESTAMP_NTZ       NOT NULL,
    AMOUNT                  NUMBER(18,4),
    CURRENCY                CHAR(3),
    CHANNEL                 VARCHAR(50),
    MERCHANT_CODE           VARCHAR(100),
    STATUS                  VARCHAR(50),

    DQ_PASSED               BOOLEAN DEFAULT TRUE,
    DQ_FAIL_REASON          VARCHAR(1000),

    _SOURCE_FILE            VARCHAR(500),
    _BRONZE_INGESTED_AT     TIMESTAMP_NTZ,
    _SILVER_LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _RECORD_HASH            VARCHAR(64)         NOT NULL,

    CONSTRAINT UQ_FINANCIAL_EVENT UNIQUE (EVENT_ID)
)
CLUSTER BY (DATE_TRUNC('DAY', EVENT_TIMESTAMP), CUSTOMER_ID)
COMMENT = 'Cleansed financial events. Typed amounts and timestamps.';

-- =============================================================================
-- TABLE: SILVER.PATIENTS
-- =============================================================================
CREATE TABLE IF NOT EXISTS SILVER.PATIENTS (
    PATIENT_SK              NUMBER AUTOINCREMENT PRIMARY KEY,
    PATIENT_ID              VARCHAR(100)        NOT NULL,
    FIRST_NAME              VARCHAR(200),
    LAST_NAME               VARCHAR(200),
    FULL_NAME               VARCHAR(400),       -- computed
    DATE_OF_BIRTH           DATE,
    AGE                     INTEGER,            -- computed
    GENDER                  VARCHAR(20),
    ADDRESS_LINE1           VARCHAR(500),
    CITY                    VARCHAR(200),
    STATE                   VARCHAR(100),
    ZIP_CODE                VARCHAR(20),
    PHONE                   VARCHAR(50),
    EMAIL                   VARCHAR(300),
    INSURANCE_ID            VARCHAR(100),
    REGISTRATION_DATE       DATE,
    STATUS                  VARCHAR(50),

    DQ_PASSED               BOOLEAN DEFAULT TRUE,
    DQ_FAIL_REASON          VARCHAR(1000),

    _BRONZE_INGESTED_AT     TIMESTAMP_NTZ,
    _SILVER_LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _LAST_UPDATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),
    _RECORD_HASH            VARCHAR(64),

    CONSTRAINT UQ_PATIENT UNIQUE (PATIENT_ID)
)
COMMENT = 'Deduplicated patient master records. Upserted via CDC stream.';

-- ─── Snowflake Tasks (auto-run CDC merge every 15 min) ───────────────────────
CREATE OR REPLACE TASK SILVER.TASK_CDC_HEALTHCARE
    WAREHOUSE = LAKEHOUSE_WH
    SCHEDULE  = '15 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.STR_HEALTHCARE_TRANSACTIONS')
AS
    CALL SILVER.SP_MERGE_HEALTHCARE_TRANSACTIONS();

CREATE OR REPLACE TASK SILVER.TASK_CDC_FINANCIAL
    WAREHOUSE = LAKEHOUSE_WH
    SCHEDULE  = '15 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.STR_FINANCIAL_EVENTS')
AS
    CALL SILVER.SP_MERGE_FINANCIAL_EVENTS();

-- Tasks start suspended — enable via Airflow or manually
ALTER TASK SILVER.TASK_CDC_HEALTHCARE SUSPEND;
ALTER TASK SILVER.TASK_CDC_FINANCIAL  SUSPEND;
