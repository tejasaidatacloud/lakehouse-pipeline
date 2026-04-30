-- =============================================================================
-- GOLD LAYER — Analytics-Ready Star Schema
-- Purpose : Fact & Dimension tables optimised for Power BI DirectQuery.
--           SCD Type 2 on slowly-changing dimensions.
-- Schema  : LAKEHOUSE_DB.GOLD
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA GOLD;
USE WAREHOUSE LAKEHOUSE_WH;

-- =============================================================================
-- DIMENSION: DIM_DATE  (pre-populated calendar table)
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.DIM_DATE (
    DATE_SK                 INTEGER             NOT NULL PRIMARY KEY,  -- YYYYMMDD
    FULL_DATE               DATE                NOT NULL,
    DAY_OF_WEEK             INTEGER,
    DAY_NAME                VARCHAR(20),
    DAY_OF_MONTH            INTEGER,
    DAY_OF_YEAR             INTEGER,
    WEEK_OF_YEAR            INTEGER,
    MONTH_NUMBER            INTEGER,
    MONTH_NAME              VARCHAR(20),
    QUARTER                 INTEGER,
    YEAR                    INTEGER,
    IS_WEEKEND              BOOLEAN,
    IS_HOLIDAY              BOOLEAN DEFAULT FALSE,
    FISCAL_YEAR             INTEGER,
    FISCAL_QUARTER          INTEGER
)
COMMENT = 'Date dimension — pre-populated calendar. No SCD needed.';

-- Populate DIM_DATE for 2020-2030
INSERT INTO GOLD.DIM_DATE
SELECT
    TO_NUMBER(TO_CHAR(d.D, 'YYYYMMDD'))         AS DATE_SK,
    d.D                                          AS FULL_DATE,
    DAYOFWEEK(d.D)                               AS DAY_OF_WEEK,
    DAYNAME(d.D)                                 AS DAY_NAME,
    DAY(d.D)                                     AS DAY_OF_MONTH,
    DAYOFYEAR(d.D)                               AS DAY_OF_YEAR,
    WEEKOFYEAR(d.D)                              AS WEEK_OF_YEAR,
    MONTH(d.D)                                   AS MONTH_NUMBER,
    MONTHNAME(d.D)                               AS MONTH_NAME,
    QUARTER(d.D)                                 AS QUARTER,
    YEAR(d.D)                                    AS YEAR,
    CASE WHEN DAYOFWEEK(d.D) IN (0,6) THEN TRUE ELSE FALSE END AS IS_WEEKEND,
    FALSE                                        AS IS_HOLIDAY,
    YEAR(d.D)                                    AS FISCAL_YEAR,
    QUARTER(d.D)                                 AS FISCAL_QUARTER
FROM (
    SELECT DATEADD('DAY', SEQ4(), '2020-01-01'::DATE) AS D
    FROM TABLE(GENERATOR(ROWCOUNT => 3650))         -- 10 years
) d
WHERE d.D NOT IN (SELECT FULL_DATE FROM GOLD.DIM_DATE);

-- =============================================================================
-- DIMENSION: DIM_PATIENT  (SCD Type 2)
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.DIM_PATIENT (
    PATIENT_DIM_SK          NUMBER AUTOINCREMENT PRIMARY KEY,  -- surrogate key
    PATIENT_ID              VARCHAR(100)        NOT NULL,       -- natural key

    -- Versioned attributes (SCD Type 2)
    FIRST_NAME              VARCHAR(200),
    LAST_NAME               VARCHAR(200),
    FULL_NAME               VARCHAR(400),
    DATE_OF_BIRTH           DATE,
    AGE_AT_LOAD             INTEGER,
    GENDER                  VARCHAR(20),
    ADDRESS_LINE1           VARCHAR(500),
    CITY                    VARCHAR(200),
    STATE                   VARCHAR(100),
    ZIP_CODE                VARCHAR(20),
    INSURANCE_ID            VARCHAR(100),
    REGISTRATION_DATE       DATE,
    STATUS                  VARCHAR(50),

    -- SCD Type 2 Control Columns
    IS_CURRENT              BOOLEAN             NOT NULL DEFAULT TRUE,
    VALID_FROM              TIMESTAMP_NTZ       NOT NULL,
    VALID_TO                TIMESTAMP_NTZ       DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
    VERSION                 INTEGER             NOT NULL DEFAULT 1,

    -- Lineage
    _SILVER_LOADED_AT       TIMESTAMP_NTZ,
    _GOLD_LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _RECORD_HASH            VARCHAR(64)
)
COMMENT = 'Patient dimension with full SCD Type 2 history.'
CLUSTER BY (IS_CURRENT, PATIENT_ID);

-- =============================================================================
-- DIMENSION: DIM_PROVIDER
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.DIM_PROVIDER (
    PROVIDER_DIM_SK         NUMBER AUTOINCREMENT PRIMARY KEY,
    PROVIDER_ID             VARCHAR(100)        NOT NULL,
    PROVIDER_NAME           VARCHAR(500),
    SPECIALTY               VARCHAR(200),
    FACILITY_CODE           VARCHAR(50),
    FACILITY_NAME           VARCHAR(500),
    REGION                  VARCHAR(100),
    STATE                   VARCHAR(100),
    IS_ACTIVE               BOOLEAN DEFAULT TRUE,

    -- SCD Type 1 (overwrite)
    _GOLD_LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _LAST_UPDATED_AT        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),

    CONSTRAINT UQ_PROVIDER UNIQUE (PROVIDER_ID)
)
COMMENT = 'Provider/facility dimension. SCD Type 1 (latest values only).';

-- =============================================================================
-- DIMENSION: DIM_INSURANCE
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.DIM_INSURANCE (
    INSURANCE_DIM_SK        NUMBER AUTOINCREMENT PRIMARY KEY,
    INSURANCE_TYPE          VARCHAR(100)        NOT NULL,
    INSURANCE_CATEGORY      VARCHAR(100),
    COVERAGE_LEVEL          VARCHAR(50),
    IS_GOVERNMENT_PLAN      BOOLEAN,

    CONSTRAINT UQ_INSURANCE UNIQUE (INSURANCE_TYPE)
);

-- =============================================================================
-- FACT TABLE: FACT_TRANSACTIONS
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.FACT_TRANSACTIONS (
    TRANSACTION_FACT_SK     NUMBER AUTOINCREMENT PRIMARY KEY,
    TRANSACTION_ID          VARCHAR(100)        NOT NULL,

    -- Foreign Keys to Dimensions
    PATIENT_DIM_SK          NUMBER              REFERENCES GOLD.DIM_PATIENT(PATIENT_DIM_SK),
    PROVIDER_DIM_SK         NUMBER              REFERENCES GOLD.DIM_PROVIDER(PROVIDER_DIM_SK),
    INSURANCE_DIM_SK        NUMBER              REFERENCES GOLD.DIM_INSURANCE(INSURANCE_DIM_SK),
    TRANSACTION_DATE_SK     INTEGER             REFERENCES GOLD.DIM_DATE(DATE_SK),
    LOAD_DATE_SK            INTEGER             REFERENCES GOLD.DIM_DATE(DATE_SK),

    -- Measures / Facts
    CLAIM_AMOUNT            NUMBER(18,2),
    APPROVED_AMOUNT         NUMBER(18,2),
    PAID_AMOUNT             NUMBER(18,2),
    OUTSTANDING_AMOUNT      NUMBER(18,2)        GENERATED ALWAYS AS (CLAIM_AMOUNT - COALESCE(PAID_AMOUNT, 0)) VIRTUAL,

    -- Descriptive Attributes (degenerate dimensions)
    PROCEDURE_CODE          VARCHAR(50),
    DIAGNOSIS_CODE          VARCHAR(50),
    PAYMENT_STATUS          VARCHAR(50),
    REGION                  VARCHAR(100),

    -- Lineage
    _SILVER_TRANSACTION_SK  NUMBER,
    _GOLD_LOADED_AT         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID        VARCHAR(100),

    CONSTRAINT UQ_FACT_TRANSACTION UNIQUE (TRANSACTION_ID)
)
CLUSTER BY (TRANSACTION_DATE_SK, REGION)
COMMENT = 'Central fact table for healthcare transactions. Grain = 1 row per transaction.';

-- =============================================================================
-- AGGREGATE TABLE: GOLD_AGG.DAILY_TRANSACTION_SUMMARY
-- Pre-aggregated for Power BI performance
-- =============================================================================
CREATE TABLE IF NOT EXISTS GOLD.DAILY_TRANSACTION_SUMMARY (
    SUMMARY_DATE            DATE                NOT NULL,
    REGION                  VARCHAR(100),
    PAYMENT_STATUS          VARCHAR(50),
    TRANSACTION_COUNT       INTEGER,
    TOTAL_CLAIM_AMOUNT      NUMBER(20,2),
    TOTAL_PAID_AMOUNT       NUMBER(20,2),
    AVG_CLAIM_AMOUNT        NUMBER(18,2),
    MAX_CLAIM_AMOUNT        NUMBER(18,2),
    UNIQUE_PATIENTS         INTEGER,
    UNIQUE_PROVIDERS        INTEGER,
    _REFRESHED_AT           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),

    CONSTRAINT PK_DAILY_SUMMARY PRIMARY KEY (SUMMARY_DATE, REGION, PAYMENT_STATUS)
)
COMMENT = 'Pre-aggregated daily summary for Power BI DirectQuery performance.';

-- ─── Grants ───────────────────────────────────────────────────────────────────
GRANT SELECT ON ALL TABLES IN SCHEMA GOLD TO ROLE ANALYST_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA GOLD TO ROLE POWERBI_ROLE;
