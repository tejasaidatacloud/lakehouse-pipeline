-- =============================================================================
-- CDC PROCESSING — Snowflake Streams + MERGE Statements
-- Purpose : Consume change records from Bronze streams and incrementally
--           merge/upsert into Silver tables.
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA SILVER;
USE WAREHOUSE LAKEHOUSE_WH;

-- =============================================================================
-- STORED PROCEDURE: SP_MERGE_HEALTHCARE_TRANSACTIONS
-- Consumes BRONZE.STR_HEALTHCARE_TRANSACTIONS and merges into Silver
-- =============================================================================
CREATE OR REPLACE PROCEDURE SILVER.SP_MERGE_HEALTHCARE_TRANSACTIONS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    v_rows_inserted   INTEGER DEFAULT 0;
    v_rows_updated    INTEGER DEFAULT 0;
    v_rows_rejected   INTEGER DEFAULT 0;
BEGIN
    -- Step 1: Merge changed rows from Bronze stream into Silver
    MERGE INTO SILVER.HEALTHCARE_TRANSACTIONS tgt
    USING (
        SELECT
            s.TRANSACTION_ID,
            s.PATIENT_ID,
            s.PROVIDER_ID,
            s.FACILITY_CODE,
            TRY_TO_DATE(s.TRANSACTION_DATE, 'YYYY-MM-DD')           AS TRANSACTION_DATE,
            s.PROCEDURE_CODE,
            s.DIAGNOSIS_CODE,
            TRY_TO_NUMBER(s.CLAIM_AMOUNT, 18, 2)                    AS CLAIM_AMOUNT,
            UPPER(TRIM(s.PAYMENT_STATUS))                           AS PAYMENT_STATUS,
            s.INSURANCE_TYPE,
            s.REGION,
            CASE
                WHEN s.TRANSACTION_ID IS NULL               THEN FALSE
                WHEN s.PATIENT_ID     IS NULL               THEN FALSE
                WHEN TRY_TO_DATE(s.TRANSACTION_DATE, 'YYYY-MM-DD') IS NULL THEN FALSE
                WHEN TRY_TO_NUMBER(s.CLAIM_AMOUNT, 18, 2) < 0      THEN FALSE
                ELSE TRUE
            END                                                      AS DQ_PASSED,
            CASE
                WHEN s.TRANSACTION_ID IS NULL               THEN 'NULL transaction_id'
                WHEN s.PATIENT_ID     IS NULL               THEN 'NULL patient_id'
                WHEN TRY_TO_DATE(s.TRANSACTION_DATE, 'YYYY-MM-DD') IS NULL THEN 'Invalid date format'
                WHEN TRY_TO_NUMBER(s.CLAIM_AMOUNT, 18, 2) < 0      THEN 'Negative claim amount'
                ELSE NULL
            END                                                      AS DQ_FAIL_REASON,
            s._SOURCE_FILE,
            s._INGESTED_AT                                           AS BRONZE_INGESTED_AT,
            s._PIPELINE_RUN_ID,
            SHA2(CONCAT_WS('|',
                COALESCE(s.TRANSACTION_ID,''),
                COALESCE(s.PATIENT_ID,''),
                COALESCE(s.CLAIM_AMOUNT,''),
                COALESCE(s.PAYMENT_STATUS,'')
            ))                                                        AS RECORD_HASH,
            s.METADATA$ACTION,
            s.METADATA$ISUPDATE,
            s.METADATA$ROW_ID
        FROM BRONZE.STR_HEALTHCARE_TRANSACTIONS s
        WHERE s.METADATA$ACTION = 'INSERT'           -- append-only stream
    ) src
    ON tgt.TRANSACTION_ID = src.TRANSACTION_ID
    WHEN MATCHED AND tgt._RECORD_HASH <> src.RECORD_HASH THEN
        UPDATE SET
            tgt.PAYMENT_STATUS      = src.PAYMENT_STATUS,
            tgt.CLAIM_AMOUNT        = src.CLAIM_AMOUNT,
            tgt.DQ_PASSED           = src.DQ_PASSED,
            tgt.DQ_FAIL_REASON      = src.DQ_FAIL_REASON,
            tgt._SILVER_LOADED_AT   = CURRENT_TIMESTAMP(),
            tgt._RECORD_HASH        = src.RECORD_HASH,
            tgt._PIPELINE_RUN_ID    = src._PIPELINE_RUN_ID
    WHEN NOT MATCHED THEN
        INSERT (
            TRANSACTION_ID, PATIENT_ID, PROVIDER_ID, FACILITY_CODE,
            TRANSACTION_DATE, PROCEDURE_CODE, DIAGNOSIS_CODE,
            CLAIM_AMOUNT, PAYMENT_STATUS, INSURANCE_TYPE, REGION,
            DQ_PASSED, DQ_FAIL_REASON,
            _SOURCE_FILE, _BRONZE_INGESTED_AT, _SILVER_LOADED_AT,
            _PIPELINE_RUN_ID, _RECORD_HASH
        )
        VALUES (
            src.TRANSACTION_ID, src.PATIENT_ID, src.PROVIDER_ID, src.FACILITY_CODE,
            src.TRANSACTION_DATE, src.PROCEDURE_CODE, src.DIAGNOSIS_CODE,
            src.CLAIM_AMOUNT, src.PAYMENT_STATUS, src.INSURANCE_TYPE, src.REGION,
            src.DQ_PASSED, src.DQ_FAIL_REASON,
            src._SOURCE_FILE, src.BRONZE_INGESTED_AT, CURRENT_TIMESTAMP(),
            src._PIPELINE_RUN_ID, src.RECORD_HASH
        );

    RETURN 'CDC merge complete';
END;
$$;


-- =============================================================================
-- STORED PROCEDURE: SP_MERGE_FINANCIAL_EVENTS
-- =============================================================================
CREATE OR REPLACE PROCEDURE SILVER.SP_MERGE_FINANCIAL_EVENTS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    MERGE INTO SILVER.FINANCIAL_EVENTS tgt
    USING (
        SELECT
            s.EVENT_ID,
            s.CUSTOMER_ID,
            s.ACCOUNT_NUMBER,
            UPPER(TRIM(s.EVENT_TYPE))                               AS EVENT_TYPE,
            TRY_TO_TIMESTAMP_NTZ(s.EVENT_TIMESTAMP)                AS EVENT_TIMESTAMP,
            TRY_TO_NUMBER(s.AMOUNT, 18, 4)                         AS AMOUNT,
            UPPER(TRIM(s.CURRENCY))                                 AS CURRENCY,
            s.CHANNEL,
            s.MERCHANT_CODE,
            UPPER(TRIM(s.STATUS))                                   AS STATUS,
            CASE
                WHEN s.EVENT_ID IS NULL THEN FALSE
                WHEN s.CUSTOMER_ID IS NULL THEN FALSE
                WHEN TRY_TO_TIMESTAMP_NTZ(s.EVENT_TIMESTAMP) IS NULL THEN FALSE
                ELSE TRUE
            END                                                      AS DQ_PASSED,
            s._SOURCE_FILE,
            s._INGESTED_AT                                           AS BRONZE_INGESTED_AT,
            s._PIPELINE_RUN_ID,
            SHA2(CONCAT_WS('|',
                COALESCE(s.EVENT_ID,''), COALESCE(s.AMOUNT,''), COALESCE(s.STATUS,'')
            ))                                                        AS RECORD_HASH
        FROM BRONZE.STR_FINANCIAL_EVENTS s
        WHERE s.METADATA$ACTION = 'INSERT'
    ) src
    ON tgt.EVENT_ID = src.EVENT_ID
    WHEN MATCHED AND tgt._RECORD_HASH <> src.RECORD_HASH THEN
        UPDATE SET
            tgt.STATUS            = src.STATUS,
            tgt.AMOUNT            = src.AMOUNT,
            tgt._SILVER_LOADED_AT = CURRENT_TIMESTAMP(),
            tgt._RECORD_HASH      = src.RECORD_HASH
    WHEN NOT MATCHED THEN
        INSERT (
            EVENT_ID, CUSTOMER_ID, ACCOUNT_NUMBER, EVENT_TYPE,
            EVENT_TIMESTAMP, AMOUNT, CURRENCY, CHANNEL, MERCHANT_CODE, STATUS,
            DQ_PASSED, _SOURCE_FILE, _BRONZE_INGESTED_AT,
            _SILVER_LOADED_AT, _PIPELINE_RUN_ID, _RECORD_HASH
        )
        VALUES (
            src.EVENT_ID, src.CUSTOMER_ID, src.ACCOUNT_NUMBER, src.EVENT_TYPE,
            src.EVENT_TIMESTAMP, src.AMOUNT, src.CURRENCY, src.CHANNEL,
            src.MERCHANT_CODE, src.STATUS,
            src.DQ_PASSED, src._SOURCE_FILE, src.BRONZE_INGESTED_AT,
            CURRENT_TIMESTAMP(), src._PIPELINE_RUN_ID, src.RECORD_HASH
        );

    RETURN 'Financial events CDC merge complete';
END;
$$;
