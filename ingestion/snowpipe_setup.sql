-- =============================================================================
-- SNOWPIPE SETUP — Near Real-Time Auto-Ingestion from S3
-- Purpose : Configure S3 external stage, file format, and Snowpipe for
--           automatic ingestion when S3 event notifications fire.
-- =============================================================================

USE DATABASE LAKEHOUSE_DB;
USE SCHEMA BRONZE;
USE WAREHOUSE LAKEHOUSE_WH;
USE ROLE SYSADMIN;

-- =============================================================================
-- STEP 1: Create Storage Integration (run once per AWS account)
-- =============================================================================
CREATE STORAGE INTEGRATION IF NOT EXISTS S3_LAKEHOUSE_INTEGRATION
    TYPE                = EXTERNAL_STAGE
    STORAGE_PROVIDER    = 'S3'
    ENABLED             = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/snowflake-lakehouse-role'
    STORAGE_ALLOWED_LOCATIONS = ('s3://lakehouse-raw-data/');

-- After creation, retrieve the IAM values to update the AWS trust policy:
-- DESC INTEGRATION S3_LAKEHOUSE_INTEGRATION;
-- Note STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID, then update
-- the trust policy in AWS IAM.

-- =============================================================================
-- STEP 2: File Formats
-- =============================================================================
CREATE FILE FORMAT IF NOT EXISTS BRONZE.FF_CSV
    TYPE                = CSV
    FIELD_DELIMITER     = ','
    RECORD_DELIMITER    = '\n'
    SKIP_HEADER         = 1
    NULL_IF             = ('NULL', 'null', 'N/A', '', '\\N')
    EMPTY_FIELD_AS_NULL = TRUE
    COMPRESSION         = AUTO
    TRIM_SPACE          = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    COMMENT             = 'Standard CSV format for healthcare/financial files';

CREATE FILE FORMAT IF NOT EXISTS BRONZE.FF_JSON
    TYPE                = JSON
    COMPRESSION         = AUTO
    STRIP_OUTER_ARRAY   = TRUE
    NULL_IF             = ('NULL', 'null')
    COMMENT             = 'Standard JSON format — assumes array of objects';

-- =============================================================================
-- STEP 3: External Stages (S3 buckets)
-- =============================================================================
CREATE STAGE IF NOT EXISTS BRONZE.STG_HEALTHCARE
    STORAGE_INTEGRATION = S3_LAKEHOUSE_INTEGRATION
    URL                 = 's3://lakehouse-raw-data/healthcare/'
    FILE_FORMAT         = BRONZE.FF_CSV
    COMMENT             = 'Healthcare transaction CSV files from source systems';

CREATE STAGE IF NOT EXISTS BRONZE.STG_FINANCIAL
    STORAGE_INTEGRATION = S3_LAKEHOUSE_INTEGRATION
    URL                 = 's3://lakehouse-raw-data/financial/'
    FILE_FORMAT         = BRONZE.FF_JSON
    COMMENT             = 'Financial event JSON files';

CREATE STAGE IF NOT EXISTS BRONZE.STG_PATIENT_API
    STORAGE_INTEGRATION = S3_LAKEHOUSE_INTEGRATION
    URL                 = 's3://lakehouse-raw-data/patients/'
    FILE_FORMAT         = BRONZE.FF_JSON
    COMMENT             = 'Patient API JSON exports';

-- Verify staged files:
-- LIST @BRONZE.STG_HEALTHCARE;

-- =============================================================================
-- STEP 4: Snowpipe Definitions (auto-ingest via SQS notifications)
-- =============================================================================
CREATE PIPE IF NOT EXISTS BRONZE.PIPE_HEALTHCARE
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest healthcare CSV from S3 → RAW_HEALTHCARE_TRANSACTIONS'
AS
COPY INTO BRONZE.RAW_HEALTHCARE_TRANSACTIONS (
    TRANSACTION_ID, PATIENT_ID, PROVIDER_ID, FACILITY_CODE,
    TRANSACTION_DATE, PROCEDURE_CODE, DIAGNOSIS_CODE,
    CLAIM_AMOUNT, PAYMENT_STATUS, INSURANCE_TYPE, REGION,
    _SOURCE_FILE, _INGESTED_AT
)
FROM (
    SELECT
        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()
    FROM @BRONZE.STG_HEALTHCARE
)
FILE_FORMAT    = (FORMAT_NAME = BRONZE.FF_CSV)
ON_ERROR       = CONTINUE
PURGE          = FALSE;

CREATE PIPE IF NOT EXISTS BRONZE.PIPE_FINANCIAL
    AUTO_INGEST = TRUE
    COMMENT     = 'Auto-ingest financial JSON from S3 → RAW_FINANCIAL_EVENTS'
AS
COPY INTO BRONZE.RAW_FINANCIAL_EVENTS (
    EVENT_ID, CUSTOMER_ID, ACCOUNT_NUMBER, EVENT_TYPE,
    EVENT_TIMESTAMP, AMOUNT, CURRENCY, CHANNEL,
    MERCHANT_CODE, STATUS, RAW_JSON,
    _SOURCE_FILE, _INGESTED_AT
)
FROM (
    SELECT
        $1:event_id::VARCHAR,
        $1:customer_id::VARCHAR,
        $1:account_number::VARCHAR,
        $1:event_type::VARCHAR,
        $1:event_timestamp::VARCHAR,
        $1:amount::VARCHAR,
        $1:currency::VARCHAR,
        $1:channel::VARCHAR,
        $1:merchant_code::VARCHAR,
        $1:status::VARCHAR,
        $1,
        METADATA$FILENAME,
        CURRENT_TIMESTAMP()
    FROM @BRONZE.STG_FINANCIAL
)
FILE_FORMAT    = (FORMAT_NAME = BRONZE.FF_JSON)
ON_ERROR       = CONTINUE;

-- =============================================================================
-- STEP 5: Post-Creation — Wire S3 Event Notification to Snowpipe SQS
-- =============================================================================
-- After creating pipes, run DESC PIPE to get the SQS ARN:
--   DESC PIPE BRONZE.PIPE_HEALTHCARE;
-- Then in AWS Console → S3 Bucket → Properties → Event Notifications:
--   - Event type: s3:ObjectCreated:*
--   - Prefix: healthcare/
--   - Destination: SQS (use the ARN from DESC PIPE)
-- Repeat for PIPE_FINANCIAL using prefix: financial/

-- Monitor pipe status:
-- SELECT SYSTEM$PIPE_STATUS('BRONZE.PIPE_HEALTHCARE');
-- SELECT * FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(TABLE_NAME => 'RAW_HEALTHCARE_TRANSACTIONS', START_TIME => DATEADD(HOURS, -1, CURRENT_TIMESTAMP())));
