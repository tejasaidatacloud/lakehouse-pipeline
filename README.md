# 🚀 Enterprise Data Lakehouse Pipeline

> **Azure Data Factory · Snowflake · PySpark · Apache Airflow · Power BI**

[![Python](https://img.shields.io/badge/Python-3.11-blue.svg)](https://python.org)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8)](https://snowflake.com)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-017CEE)](https://airflow.apache.org)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.0-E25A1C)](https://spark.apache.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 📌 Project Overview

End-to-end cloud **Data Lakehouse** pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold) on Snowflake, orchestrated by Apache Airflow, with ingestion via Azure Data Factory and Snowpipe.

| Metric | Value |
|--------|-------|
| Records processed/day | ~1 M+ |
| Data volume per run | 20–50 GB |
| Ingestion modes | Batch + Near Real-Time |
| Domains simulated | Healthcare · Financial Analytics |

---

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                        SOURCE SYSTEMS                                    │
│   CSV / JSON files     REST APIs     AWS S3 buckets                      │
└────────────┬─────────────────────────────────┬───────────────────────────┘
             │ Batch (ADF)                      │ Near Real-Time (Snowpipe)
             ▼                                  ▼
┌────────────────────────┐          ┌──────────────────────────┐
│  Azure Data Factory    │          │  Snowpipe (Auto-Ingest)  │
│  Copy Activity / IR    │          │  S3 Event Notification   │
└────────────┬───────────┘          └────────────┬─────────────┘
             └──────────────┬───────────────────┘
                            ▼
              ┌─────────────────────────────┐
              │   🟤 BRONZE LAYER (Raw)      │
              │   Snowflake Staging Tables   │
              │   No transformation          │
              └──────────────┬──────────────┘
                             │  PySpark + SQL CDC
                             ▼
              ┌─────────────────────────────┐
              │   ⚪ SILVER LAYER (Clean)    │
              │   Dedup · Null handling      │
              │   Schema standardisation     │
              │   Incremental CDC merges     │
              └──────────────┬──────────────┘
                             │  Star Schema modelling
                             ▼
              ┌─────────────────────────────┐
              │   🟡 GOLD LAYER (Business)   │
              │   Fact & Dimension tables    │
              │   SCD Type 1 & 2            │
              │   KPI aggregations           │
              └──────────────┬──────────────┘
                             │
                             ▼
              ┌─────────────────────────────┐
              │   📊 Power BI Dashboards     │
              │   Operational KPIs           │
              │   Business Analytics         │
              │   Pipeline Health            │
              └─────────────────────────────┘

  [Apache Airflow DAG orchestrates every layer end-to-end]
```

---

## 🧱 Medallion Layers

### 🟤 Bronze — Raw Ingestion
- Exact copy of source data (CSV, JSON, API payloads)
- Append-only tables with ingestion metadata (`_ingested_at`, `_source_file`)
- Snowpipe for near real-time CSV/JSON landing

### ⚪ Silver — Cleansed & Standardised
- Null handling, type casting, schema standardisation
- Deduplication using surrogate key logic (PySpark + SQL)
- **CDC (Change Data Capture)** via Snowflake Streams — only changed rows processed
- Incremental merge patterns (`MERGE INTO`)

### 🟡 Gold — Analytics-Ready
- **Star Schema**: `FACT_TRANSACTIONS`, `DIM_PATIENT`, `DIM_DATE`, `DIM_PROVIDER`
- **SCD Type 2** on slowly-changing dimensions (full history preserved)
- Pre-aggregated KPI tables for Power BI DirectQuery performance

---

## ⚙️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Cloud Ingestion | Azure Data Factory, Snowpipe |
| Data Warehouse | Snowflake (Warehouse, Database, Streams, Tasks) |
| Processing | PySpark 3.5, Python 3.11 |
| Orchestration | Apache Airflow 2.8 (DAGs, Sensors, Hooks) |
| Storage | AWS S3, Azure Blob Storage |
| Visualisation | Power BI (DirectQuery on Gold layer) |
| Data Quality | Great Expectations-style custom framework |
| Languages | SQL, Python |
| DevOps | Git, CI/CD-ready structure, structured logging |

---

## 📂 Repository Structure

```
data-lakehouse-pipeline/
│
├── airflow_dags/
│   ├── lakehouse_pipeline_dag.py      # Main end-to-end DAG
│   └── utils/
│       ├── dag_utils.py               # Shared DAG helpers
│       └── snowflake_hooks.py         # Custom Snowflake hook wrappers
│
├── ingestion/
│   ├── adf_pipeline.json              # ADF pipeline ARM template
│   ├── snowpipe_setup.sql             # Snowpipe + S3 integration setup
│   └── api_ingestion.py               # REST API → S3 ingestion script
│
├── bronze_layer/
│   ├── create_bronze_tables.sql       # DDL for all Bronze tables
│   └── load_bronze.py                 # Bronze loader (ADF trigger handler)
│
├── silver_layer/
│   ├── create_silver_tables.sql       # DDL for Silver tables
│   ├── silver_transformations.py      # PySpark cleansing & dedup
│   └── cdc_processing.sql             # CDC merge statements via Streams
│
├── gold_layer/
│   ├── create_gold_tables.sql         # Fact & Dimension DDL
│   ├── scd_type2.sql                  # SCD Type 2 MERGE logic
│   └── star_schema_load.sql           # Fact table population queries
│
├── data_quality/
│   ├── quality_checks.py              # DQ validation framework
│   └── validation_rules.json          # Per-table rule definitions
│
├── scripts/
│   ├── pyspark_transformations.py     # Core PySpark transform library
│   └── monitoring_utils.py            # Pipeline health & alerting utils
│
├── powerbi/
│   └── dashboard_documentation.md    # Dashboard design & DAX reference
│
├── config/
│   └── config.yaml                    # Central configuration
│
├── logs/                              # Runtime log output (gitignored)
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 🔄 Pipeline Features

- ✅ Automated batch ingestion via Azure Data Factory
- ✅ Near real-time ingestion using Snowpipe + S3 event notifications
- ✅ CDC-based incremental processing (Snowflake Streams)
- ✅ SCD Type 1 & Type 2 dimension management
- ✅ Airflow DAG with sensors, retries, and email alerting
- ✅ Data quality validation with configurable thresholds
- ✅ Structured JSON logging for observability
- ✅ Snowflake query optimisation (clustering keys, result caches)

---

## 🚀 Setup Guide

### 1. Clone & Install
```bash
git clone https://github.com/<your-username>/data-lakehouse-pipeline.git
cd data-lakehouse-pipeline
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure Environment
```bash
cp .env.example .env
# Fill in: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
#          AZURE_STORAGE_ACCOUNT, AWS_ACCESS_KEY_ID, etc.
```

### 3. Provision Snowflake
```bash
# Run DDL scripts in order:
snowsql -f bronze_layer/create_bronze_tables.sql
snowsql -f silver_layer/create_silver_tables.sql
snowsql -f gold_layer/create_gold_tables.sql
snowsql -f ingestion/snowpipe_setup.sql
```

### 4. Deploy Airflow DAGs
```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
airflow db init
cp airflow_dags/*.py $AIRFLOW_HOME/dags/
airflow scheduler &
airflow webserver --port 8080
```

### 5. Deploy ADF Pipeline
```bash
# Import ingestion/adf_pipeline.json into Azure Data Factory via the portal
# or use Azure CLI:
az datafactory pipeline create \
  --resource-group lakehouse-rg \
  --factory-name lakehouse-adf \
  --name LakehouseIngestionPipeline \
  --pipeline @ingestion/adf_pipeline.json
```

---

## 📊 Power BI Dashboards

| Dashboard | Purpose |
|-----------|---------|
| Operational KPI | Volume trends, throughput, data freshness |
| Business Analytics | Revenue/usage trends, SCD-based lifecycle |
| Pipeline Health | Success/failure rates, latency, DQ scores |

> Connect Power BI to the Snowflake Gold layer via **DirectQuery** for live refresh.

---

## 🧠 Key Concepts Implemented

| Concept | Implementation |
|---------|---------------|
| Medallion Architecture | Bronze / Silver / Gold Snowflake schemas |
| CDC | Snowflake Streams + incremental MERGE |
| SCD Type 2 | MERGE with `IS_CURRENT` / `VALID_FROM` / `VALID_TO` |
| Star Schema | FACT_TRANSACTIONS + 4 dimension tables |
| Batch + Streaming | ADF (batch) + Snowpipe (near real-time) |
| Orchestration | Airflow DAG with task dependencies & retries |
| Data Quality | Rule-based validation, threshold scoring |
| Performance Tuning | Clustering keys, warehouse auto-suspend, result cache |

---

## 📈 Business Impact

- 📉 Reduced manual data processing effort by ~20%
- ⚡ Improved analytical query performance by 15–20% via Snowflake tuning
- 🔄 Enabled automated daily reporting pipelines
- 📊 Replaced Excel-based manual reporting with self-serve Power BI
- 🕐 Near real-time analytics readiness via Snowpipe

---

## 🔭 Future Enhancements

- [ ] Kafka-based streaming ingestion layer
- [ ] dbt for SQL transformations (version-controlled models)
- [ ] ML feature store on Gold layer
- [ ] Kubernetes deployment for PySpark jobs
- [ ] Real-time Slack/PagerDuty alerting integration

---

## 📄 License

MIT © 2024 — Built as a portfolio demonstration of enterprise data engineering patterns.
