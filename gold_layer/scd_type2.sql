-- =============================================================================
-- SCD TYPE 2 — Slowly Changing Dimension Logic
-- Target : GOLD.DIM_PATIENT
-- Logic  : On attribute change → expire current row (set VALID_TO, IS_CURRENT=F)
--          and insert new row with IS_CURRENT=T and incremented VERSION
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA GOLD;
USE WAREHOUSE LAKEHOUSE_WH;

-- =============================================================================
-- STORED PROCEDURE: SP_SCD2_PATIENT
-- =============================================================================
CREATE OR REPLACE PROCEDURE GOLD.SP_SCD2_PATIENT(p_run_id VARCHAR)
RETURNS OBJECT
LANGUAGE SQL
AS
$$
DECLARE
    v_expired    INTEGER DEFAULT 0;
    v_inserted   INTEGER DEFAULT 0;
    v_new        INTEGER DEFAULT 0;
    v_result     OBJECT;
BEGIN
    -- ── Step 1: Expire rows where tracked attributes have changed ─────────────
    UPDATE GOLD.DIM_PATIENT tgt
    SET
        IS_CURRENT  = FALSE,
        VALID_TO    = CURRENT_TIMESTAMP()
    FROM SILVER.PATIENTS src
    WHERE tgt.PATIENT_ID    = src.PATIENT_ID
      AND tgt.IS_CURRENT    = TRUE
      AND tgt._RECORD_HASH  <> SHA2(CONCAT_WS('|',
            COALESCE(src.FIRST_NAME,''),
            COALESCE(src.LAST_NAME,''),
            COALESCE(src.ADDRESS_LINE1,''),
            COALESCE(src.CITY,''),
            COALESCE(src.STATE,''),
            COALESCE(src.ZIP_CODE,''),
            COALESCE(src.INSURANCE_ID,''),
            COALESCE(TO_VARCHAR(src.STATUS),'')
        ));

    v_expired := SQLROWCOUNT;

    -- ── Step 2: Insert new versions for changed / new patients ───────────────
    INSERT INTO GOLD.DIM_PATIENT (
        PATIENT_ID,
        FIRST_NAME, LAST_NAME, FULL_NAME,
        DATE_OF_BIRTH, AGE_AT_LOAD, GENDER,
        ADDRESS_LINE1, CITY, STATE, ZIP_CODE,
        INSURANCE_ID, REGISTRATION_DATE, STATUS,
        IS_CURRENT, VALID_FROM, VALID_TO, VERSION,
        _SILVER_LOADED_AT, _GOLD_LOADED_AT, _RECORD_HASH
    )
    SELECT
        src.PATIENT_ID,
        src.FIRST_NAME,
        src.LAST_NAME,
        TRIM(COALESCE(src.FIRST_NAME,'') || ' ' || COALESCE(src.LAST_NAME,'')),
        src.DATE_OF_BIRTH,
        DATEDIFF('YEAR', src.DATE_OF_BIRTH, CURRENT_DATE())       AS AGE_AT_LOAD,
        src.GENDER,
        src.ADDRESS_LINE1,
        src.CITY,
        src.STATE,
        src.ZIP_CODE,
        src.INSURANCE_ID,
        src.REGISTRATION_DATE,
        src.STATUS,
        TRUE                                                       AS IS_CURRENT,
        CURRENT_TIMESTAMP()                                        AS VALID_FROM,
        '9999-12-31'::TIMESTAMP_NTZ                                AS VALID_TO,
        COALESCE(
            (SELECT MAX(VERSION) + 1 FROM GOLD.DIM_PATIENT dp
             WHERE dp.PATIENT_ID = src.PATIENT_ID), 1
        )                                                          AS VERSION,
        src._SILVER_LOADED_AT,
        CURRENT_TIMESTAMP(),
        SHA2(CONCAT_WS('|',
            COALESCE(src.FIRST_NAME,''),  COALESCE(src.LAST_NAME,''),
            COALESCE(src.ADDRESS_LINE1,''), COALESCE(src.CITY,''),
            COALESCE(src.STATE,''),         COALESCE(src.ZIP_CODE,''),
            COALESCE(src.INSURANCE_ID,''),  COALESCE(TO_VARCHAR(src.STATUS),'')
        ))
    FROM SILVER.PATIENTS src
    -- New patients OR patients whose current dim row was just expired
    WHERE NOT EXISTS (
        SELECT 1 FROM GOLD.DIM_PATIENT dp
        WHERE dp.PATIENT_ID = src.PATIENT_ID
          AND dp.IS_CURRENT  = TRUE
    );

    v_inserted := SQLROWCOUNT;

    v_result := OBJECT_CONSTRUCT(
        'status',         'success',
        'rows_expired',   v_expired,
        'rows_inserted',  v_inserted,
        'run_id',         p_run_id
    );

    RETURN v_result;

EXCEPTION
    WHEN OTHER THEN
        RETURN OBJECT_CONSTRUCT(
            'status',  'error',
            'message', SQLERRM,
            'run_id',  p_run_id
        );
END;
$$;
