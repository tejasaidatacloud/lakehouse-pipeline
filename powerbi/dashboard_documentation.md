# Power BI Dashboard Documentation

## Connection Setup

Connect Power BI to Snowflake via **DirectQuery** (for live refresh) or **Import** (for performance).

### Snowflake Connection String
- Server: `<account>.snowflakecomputing.com`
- Database: `LAKEHOUSE_DB`
- Schema: `GOLD`
- Warehouse: `LAKEHOUSE_WH`
- Role: `POWERBI_ROLE`

---

## Dashboard 1 — Operational KPI Dashboard

**Purpose:** Real-time monitoring of transaction volumes, processing throughput, and data freshness.

### Key Visuals
| Visual | Type | Source Table | Measure |
|--------|------|-------------|---------|
| Daily Transaction Volume | Line Chart | FACT_TRANSACTIONS + DIM_DATE | COUNT(TRANSACTION_FACT_SK) |
| Revenue by Region | Bar Chart | FACT_TRANSACTIONS + DIM_DATE | SUM(CLAIM_AMOUNT) |
| Payment Status Breakdown | Donut | FACT_TRANSACTIONS | COUNT by PAYMENT_STATUS |
| Data Freshness Indicator | Card | FACT_TRANSACTIONS | MAX(_GOLD_LOADED_AT) |
| Pipeline Health Score | Gauge | DAILY_TRANSACTION_SUMMARY | AVG pass rate |

### Key DAX Measures
```dax
Total Claims = SUM(FACT_TRANSACTIONS[CLAIM_AMOUNT])

Approval Rate =
    DIVIDE(
        CALCULATE(COUNT(FACT_TRANSACTIONS[TRANSACTION_FACT_SK]),
                  FACT_TRANSACTIONS[PAYMENT_STATUS] = "APPROVED"),
        COUNT(FACT_TRANSACTIONS[TRANSACTION_FACT_SK])
    )

Data Freshness (hours) =
    DATEDIFF(
        MAX(FACT_TRANSACTIONS[_GOLD_LOADED_AT]),
        NOW(),
        HOUR
    )

MoM Growth =
    VAR CurrentMonth = [Total Claims]
    VAR PrevMonth =
        CALCULATE([Total Claims],
                  DATEADD(DIM_DATE[FULL_DATE], -1, MONTH))
    RETURN DIVIDE(CurrentMonth - PrevMonth, PrevMonth)
```

---

## Dashboard 2 — Business Analytics Dashboard

**Purpose:** Revenue trends, customer lifecycle analysis, segment performance.

### Key Visuals
| Visual | Type | Source | Measure |
|--------|------|--------|---------|
| Patient Lifecycle Funnel | Funnel | DIM_PATIENT | Count by STATUS |
| Revenue by Insurance Type | Treemap | FACT_TRANSACTIONS + DIM_INSURANCE | SUM(CLAIM_AMOUNT) |
| SCD History Timeline | Table | DIM_PATIENT | VALID_FROM / VALID_TO |
| Top Providers by Volume | Bar | FACT_TRANSACTIONS + DIM_PROVIDER | Transaction count |
| Regional Heatmap | Map | FACT_TRANSACTIONS | SUM by REGION |

### SCD Type 2 Usage in Power BI
To show historical patient attributes at a point in time:
```dax
-- Use the bi-temporal filter in your report
-- Filter DIM_PATIENT to IS_CURRENT = TRUE for latest state
-- Filter DIM_PATIENT to VALID_FROM <= [date] AND VALID_TO > [date] for historical
```

---

## Dashboard 3 — Pipeline Health Dashboard

**Purpose:** DevOps / data engineering monitoring — pipeline success rates, latency, DQ scores.

### Key Visuals
| Visual | Type | Source | Measure |
|--------|------|--------|---------|
| Pipeline Success Rate | KPI Card | PIPELINE_RUN_LOG | % COMPLETED status |
| Avg Job Duration | Line Chart | PIPELINE_RUN_LOG | AVG(DURATION_SECONDS) |
| DQ Score by Layer | Column Chart | Quality check results | DQ pass rate |
| Failed Jobs Log | Table | PIPELINE_RUN_LOG | WHERE STATUS = 'FAILED' |
| Records Loaded per Day | Area Chart | PIPELINE_RUN_LOG | SUM(RECORDS_LOADED) |

---

## Row-Level Security

Apply RLS in Power BI for regional data isolation:
```dax
-- RLS Filter on FACT_TRANSACTIONS
[REGION] = USERPRINCIPALNAME()
-- Or use a security mapping table: USER_REGION_MAP
```

---

## Refresh Schedule

| Dashboard | Refresh Type | Frequency |
|-----------|-------------|-----------|
| Operational KPI | DirectQuery | Real-time (live) |
| Business Analytics | Scheduled Import | Daily at 06:00 UTC |
| Pipeline Health | Scheduled Import | Every 4 hours |
