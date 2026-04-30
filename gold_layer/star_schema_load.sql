-- =============================================================================
-- STAR SCHEMA LOAD — Fact Table Population & Aggregate Refresh
-- Purpose : Populate FACT_TRANSACTIONS from Silver, refresh daily summary.
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA GOLD;
USE WAREHOUSE LAKEHOUSE_WH;

-- =============================================================================
-- STORED PROCEDURE: SP_LOAD_FACT_TRANSACTIONS
-- Incremental load — only processes records not yet in the fact table
-- =============================================================================
CREATE OR REPLACE PROCEDURE GOLD.SP_LOAD_FACT_TRANSACTIONS(p_run_id VARCHAR)
RETURNS OBJECT
LANGUAGE SQL
AS
$$
DECLARE
    v_rows_inserted INTEGER DEFAULT 0;
BEGIN
    INSERT INTO GOLD.FACT_TRANSACTIONS (
        TRANSACTION_ID,
        PATIENT_DIM_SK,
        PROVIDER_DIM_SK,
        INSURANCE_DIM_SK,
        TRANSACTION_DATE_SK,
        LOAD_DATE_SK,
        CLAIM_AMOUNT,
        APPROVED_AMOUNT,
        PAID_AMOUNT,
        PROCEDURE_CODE,
        DIAGNOSIS_CODE,
        PAYMENT_STATUS,
        REGION,
        _SILVER_TRANSACTION_SK,
        _GOLD_LOADED_AT,
        _PIPELINE_RUN_ID
    )
    SELECT
        s.TRANSACTION_ID,

        -- Dimension lookups (current versions only for SCD2)
        dp.PATIENT_DIM_SK,
        prov.PROVIDER_DIM_SK,
        ins.INSURANCE_DIM_SK,

        -- Date surrogate keys
        TO_NUMBER(TO_CHAR(s.TRANSACTION_DATE, 'YYYYMMDD'))   AS TRANSACTION_DATE_SK,
        TO_NUMBER(TO_CHAR(CURRENT_DATE(), 'YYYYMMDD'))        AS LOAD_DATE_SK,

        s.CLAIM_AMOUNT,
        CASE
            WHEN s.PAYMENT_STATUS = 'APPROVED' THEN s.CLAIM_AMOUNT
            WHEN s.PAYMENT_STATUS = 'PARTIAL'  THEN s.CLAIM_AMOUNT * 0.75
            ELSE 0
        END                                                   AS APPROVED_AMOUNT,
        CASE
            WHEN s.PAYMENT_STATUS = 'PAID'     THEN s.CLAIM_AMOUNT
            WHEN s.PAYMENT_STATUS = 'PARTIAL'  THEN s.CLAIM_AMOUNT * 0.60
            ELSE 0
        END                                                   AS PAID_AMOUNT,

        s.PROCEDURE_CODE,
        s.DIAGNOSIS_CODE,
        s.PAYMENT_STATUS,
        s.REGION,
        s.TRANSACTION_SK,
        CURRENT_TIMESTAMP(),
        p_run_id

    FROM SILVER.HEALTHCARE_TRANSACTIONS s
    -- Lookup current patient dimension record
    LEFT JOIN GOLD.DIM_PATIENT dp
        ON dp.PATIENT_ID  = s.PATIENT_ID
       AND dp.IS_CURRENT  = TRUE
    -- Lookup provider
    LEFT JOIN GOLD.DIM_PROVIDER prov
        ON prov.PROVIDER_ID = s.PROVIDER_ID
    -- Lookup insurance
    LEFT JOIN GOLD.DIM_INSURANCE ins
        ON ins.INSURANCE_TYPE = s.INSURANCE_TYPE

    -- Incremental: skip already-loaded transactions
    WHERE s.DQ_PASSED = TRUE
      AND NOT EXISTS (
          SELECT 1 FROM GOLD.FACT_TRANSACTIONS ft
          WHERE ft.TRANSACTION_ID = s.TRANSACTION_ID
      );

    v_rows_inserted := SQLROWCOUNT;

    RETURN OBJECT_CONSTRUCT(
        'status',         'success',
        'rows_inserted',  v_rows_inserted,
        'run_id',         p_run_id
    );
END;
$$;


-- =============================================================================
-- STORED PROCEDURE: SP_REFRESH_DAILY_SUMMARY
-- Upserts the daily aggregation table for Power BI
-- =============================================================================
CREATE OR REPLACE PROCEDURE GOLD.SP_REFRESH_DAILY_SUMMARY(p_run_date DATE DEFAULT NULL)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    v_run_date DATE;
BEGIN
    v_run_date := COALESCE(p_run_date, CURRENT_DATE() - 1);  -- default: yesterday

    -- Delete existing rows for the run date (idempotent)
    DELETE FROM GOLD.DAILY_TRANSACTION_SUMMARY
    WHERE SUMMARY_DATE = v_run_date;

    -- Re-aggregate from fact table
    INSERT INTO GOLD.DAILY_TRANSACTION_SUMMARY
    SELECT
        dd.FULL_DATE                    AS SUMMARY_DATE,
        f.REGION,
        f.PAYMENT_STATUS,
        COUNT(*)                        AS TRANSACTION_COUNT,
        SUM(f.CLAIM_AMOUNT)             AS TOTAL_CLAIM_AMOUNT,
        SUM(f.PAID_AMOUNT)              AS TOTAL_PAID_AMOUNT,
        AVG(f.CLAIM_AMOUNT)             AS AVG_CLAIM_AMOUNT,
        MAX(f.CLAIM_AMOUNT)             AS MAX_CLAIM_AMOUNT,
        COUNT(DISTINCT f.PATIENT_DIM_SK)  AS UNIQUE_PATIENTS,
        COUNT(DISTINCT f.PROVIDER_DIM_SK) AS UNIQUE_PROVIDERS,
        CURRENT_TIMESTAMP()
    FROM GOLD.FACT_TRANSACTIONS f
    JOIN GOLD.DIM_DATE dd
        ON dd.DATE_SK = f.TRANSACTION_DATE_SK
    WHERE dd.FULL_DATE = v_run_date
    GROUP BY 1, 2, 3;

    RETURN 'Daily summary refreshed for ' || v_run_date::VARCHAR;
END;
$$;
