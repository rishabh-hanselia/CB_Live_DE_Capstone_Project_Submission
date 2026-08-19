# AtliQ Commerce End-to-End Enterprise Data Platform

[![CI Data Pipeline & dbt Validation](https://github.com/rishabh-hanselia/CB_live_DE_Capstone_atliq_gold/actions/workflows/ci.yml/badge.svg)](https://github.com/rishabh-hanselia/CB_live_DE_Capstone_atliq_gold/actions)
[![Airflow Pipeline Status](https://img.shields.io/badge/Airflow-Scheduled%20DAGs-blue?logo=apacheairflow)](https://airflow.apache.org/)
![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-Ingestion-blue?logo=microsoftazure)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Confluent%20Cloud-black?logo=apachekafka)
![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-Unity%20Catalog%20%7C%20Delta-orange?logo=databricks)
![dbt-databricks](https://img.shields.io/badge/dbt--databricks-1.12-FF694B?logo=dbt)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-DirectQuery-blueviolet?logo=powerbi)

An enterprise-grade, dual-lane (Batch & Speed) analytical data platform built for **AtliQ Commerce**. This repository brings together both Phase 1 (Batch Pipeline) and Phase 2 (Streaming Pipeline).

- **Phase 1 (Batch)**: Seamlessly transitions daily retail transaction data from an operational Azure SQL Database (OLTP) into an analytical lakehouse on Azure Databricks (OLAP) using Delta Lake and Unity Catalog, with executive business intelligence delivered through Microsoft Fabric & Power BI.
- **Phase 2 (Stream)**: A real-time speed lane that continuously streams live operational data (order events) via Apache Kafka into a Databricks Structured Streaming pipeline using the Medallion Architecture, orchestrated with Apache Airflow for periodic maintenance.

---

## 🏗️ End-to-End Architecture

### Phase 1: Batch Operational Layer

![Phase 1 Batch End-to-End Architecture](batch/docs/atliq_commerce_architecture.svg)

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                     OPERATIONAL LAYER (OLTP)                                           │
│  Azure SQL Database (customers, orders, order_items, products, supplier_price_list, etl.control_table) │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ Incremental Batch Extract (WHERE updated_at > last_loaded_at)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                     INGESTION & STAGING (BRONZE)                                       │
│  Azure Data Factory (ADF) Master Pipeline ──> ADLS Gen2 (Raw JSON/Parquet Files)                       │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark MERGE INTO (Deduplication & Schema Enforcement)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLEANSED LAKEHOUSE LAYER (SILVER)                                    │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.silver.*)                                 │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ dbt build & Automated Data Quality Assertions
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   DIMENSIONAL MODELING LAYER (GOLD)                                    │
│  Star Schema Delta Lake Tables (atliq.gold.fact_sales, dim_customer, dim_product, dim_date)            │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ DirectQuery via Databricks Serverless SQL Warehouse
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                    BUSINESS INTELLIGENCE LAYER (BI)                                    │
│  Microsoft Fabric / Power BI Dashboard (Executive Sales Metrics & Margin Analytics)                    │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### Phase 2: Speed Lane (Streaming) Layer

![Phase 2 Stream End-to-End Architecture](stream/phase2_architecture.png)

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                     OPERATIONAL LAYER (OLTP)                                           │
│  Live transactional events generated via Python Producer Simulator                                       │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ Continuous Push (Keyed by order_id)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                        EVENT STREAMING LAYER                                           │
│  Confluent Cloud Apache Kafka (Topic: atliq.orders.events)                                             │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Structured Streaming (spark.readStream.format("kafka"))
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   BRONZE LAYER (RAW INGESTION)                                         │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.bronze_order_events)            │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Stream: JSON Parsing, Deduplication by event_id, 10-Min Watermark
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   SILVER LAYER (CLEANSED LAKEHOUSE)                                    │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.silver_order_events)            │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Stream: 5-Minute Tumbling Window Aggregations (Revenue & Count)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   GOLD LAYER (REAL-TIME TICKER)                                        │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.gold_revenue_5min)              │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ Apache Airflow Scheduled Ops (Data Quality Gate, OPTIMIZE, Daily Rollup)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   SCHEDULED BATCH AGGREGATES                                           │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.gold_daily_summary)             │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Repository Structure

### Batch Repository (Phase 1)
```text
batch/
├── .github/
│   └── workflows/
│       └── ci.yml                   # M7: GitHub Actions CI workflow (dbt compilation & quality tests)
├── 01_source_oltp/                  # M1: Source OLTP schema, watermarking & transaction simulator
│   ├── data_generator/
│   │   └── daily_order_simulator.py # Daily Python transaction simulator
│   ├── etl_control/
│   │   └── etl_control_table.sql    # Incremental watermarking table DDL
│   ├── oltp_schema/
│   │   └── schema_ddl.sql           # Azure SQL DDL for source tables
│   └── seed_data/                   
│       ├── insert_customers.sql     # Baseline data seed file
│       ├── insert_order_items.sql   # Baseline data seed file
│       ├── insert_orders.sql        # Baseline data seed file
│       ├── insert_payments.sql      # Baseline data seed file
│       ├── insert_products.sql      # Baseline data seed file
│       ├── load_csvs.py             # Script to load initial CSV files
│       ├── marketing_spend.csv      # Seed CSV dataset
│       └── supplier_price_list.csv  # Seed CSV dataset
├── 02_ingestion_adf/                # M2 & M5: Metadata-driven ADF orchestration
│   ├── pipelines/
│   │   └── pl_atliq_master_ingestion.json # Exported ADF JSON pipeline definition
│   └── triggers/
│       └── trig_nightly_schedule.png      # Nightly trigger configuration screenshot
├── 03_silver_databricks/            # M3: Bronze to Silver transformations
│   └── Silver_Pipeline.ipynb        # PySpark Notebook for incremental Delta MERGE INTO
├── 04_gold_dbt/                     # M4 & M7: Silver to Gold dbt modeling
│   ├── models/                      # Staging view definitions and Star schema models (fact_sales, dim_*)
│   ├── tests/                       # Custom generic data quality tests
│   └── dbt_project.yml              # Project configuration (dynamic target locations)
├── 05_bi_fabric/                    # M6: Reporting and dashboards (Directory prepared for Fabric deliverables)
│   ├── Fabric_App/                  # The fabric app resides here
│   ├── Atliq Commerce.pbix          # Power BI Dashboard file
│   ├── Atliq_Commerce_Dashboard.png # Dashboard screenshot
│   ├── Fabric_App_screenshot.png    # Fabric app screenshot
│   ├── Fabric_App_video.gif         # Fabric app video showcase
│   ├── Lakehouse_Fabric.png         # Fabric Lakehouse view screenshot
│   └── Semantic_Model.png           # Semantic model relationships screenshot
├── docs/                            # Documentation deliverables
│   ├── architecture_writeup.md      # Detailed write-up on OLTP vs OLAP & sync mechanism
│   ├── atliq_commerce_architecture.svg # End-to-End Architecture Diagram
│   ├── first_pipeline _run_output.png  # Initial pipeline run output screenshot
│   └── second_pipeline _run_output.png # Incremental pipeline run output screenshot
└── .gitignore                       # Python, VS Code, and dbt ignores
```

### Stream Repository (Phase 2)
```text
stream/
├── airflow/
│   └── dags/
│       └── atliq_streaming_ops_dag.py           # Hourly Airflow DAG for streaming operations
├── databricks/
│   └── Capstone_Phase_2_bronze_to_gold.ipynb    # PySpark Notebook for Structured Streaming
├── documentation/
│   └── writeup.md                               # Architectural write-up (Batch vs Speed Lane)
├── producer/
│   ├── .env.example                             # Template for Confluent Cloud credentials
│   └── order_event_producer.py                  # Python Kafka Producer simulating live events
├── screenshots/
│   ├── DAG_failure_screenshot.png               # Screenshot of DQ gate failing (0 events)
│   └── DAG_success_screenshot.png               # Screenshot of successful DAG execution
└── phase2_architecture.png                      # Phase 2 End-to-End Architecture Diagram
```

---

## ⚡ Key Pipeline Capabilities

**Batch Capabilities (Phase 1):**
1. **Incremental Load & Idempotency**: Watermark tracking via `etl.control_table` ensures only updated records are fetched.
2. **Silver Delta MERGE Logic**: PySpark `MERGE INTO` operations handle updates without duplicating rows.
3. **Gold Star Schema & Data Quality Gates**: Transformed via dbt into a Star Schema with integrated data assertions.
4. **CI/CD & Automated Governance**: Automated GitHub Actions validation.

**Streaming Capabilities (Phase 2):**
1. **Kafka Event Streaming & Strict Ordering**: Events keyed by `order_id` ensure chronological processing.
2. **Databricks Structured Streaming**: Continuous ingestion (Bronze), deduplication/watermarking (Silver), and 5-minute tumbling windows (Gold).
3. **Airflow Orchestration & Quality Gates**: Active data quality gates guard reporting, along with scheduled Delta `OPTIMIZE` maintenance.

---

## 🛠️ Tech Stack

*   **Database (OLTP)**: Azure SQL Database
*   **Event Transport**: Apache Kafka (Confluent Cloud)
*   **Orchestration**: Azure Data Factory (ADF), Apache Airflow
*   **Compute & Storage**: Azure Databricks (Serverless SQL Warehouses, Structured Streaming), Delta Lake, ADLS Gen2
*   **Transformation**: PySpark, dbt (dbt-databricks v1.12)
*   **CI/CD**: GitHub Actions
*   **Visualization**: Microsoft Fabric / Power BI (DirectQuery mode)

---

## 📊 Analytics & Reporting

The Microsoft Fabric / Power BI dashboard leverages a **OneLake shortcut** pointing to the ADLS Gen2 path of the Gold layer:
*   **Revenue Trend**: tracked by month and quarter.
*   **Top Products**: sliced by product and category.
*   **Top Cities**: distributed by customer city.
*   **New vs Returning Customers**: Analyzes customers by signup cohort vs. order month.

---

## 📄 Documentation Deliverables

### Phase 1 Deliverables
*   **OLTP Source & Simulator**: Found in [`batch/01_source_oltp/`](batch/01_source_oltp/), including schema, seed data, control table, and Python simulator.
*   **ADF Ingestion Pipeline**: Exported JSON definition at [`batch/02_ingestion_adf/pipelines/pl_atliq_master_ingestion.json`](batch/02_ingestion_adf/pipelines/pl_atliq_master_ingestion.json).
*   **Databricks Silver & Gold Transformations**: PySpark merge notebook in [`batch/03_silver_databricks/`](batch/03_silver_databricks/) and dbt project with tests in [`batch/04_gold_dbt/`](batch/04_gold_dbt/).
*   **Nightly Trigger Schedule**: Screenshot of ADF schedule at [`batch/02_ingestion_adf/triggers/trig_nightly_schedule.png`](batch/02_ingestion_adf/triggers/trig_nightly_schedule.png).
*   **Fabric Dashboard & App**: Power BI file, screenshots, and the Fabric app folder (`Fabric_App/`) located in [`batch/05_bi_fabric/`](batch/05_bi_fabric/).
*   **Architecture & Sync Write-Up**: Detailed explanation available at [`batch/docs/architecture_writeup.md`](batch/docs/architecture_writeup.md).

### Phase 2 Deliverables
*   **Kafka Producer**: Found in [`stream/producer/order_event_producer.py`](stream/producer/order_event_producer.py).
*   **Databricks Streaming Notebook**: Available at [`stream/databricks/Capstone_Phase_2_bronze_to_gold.ipynb`](stream/databricks/Capstone_Phase_2_bronze_to_gold.ipynb).
*   **Airflow Operations DAG**: Located at [`stream/airflow/dags/atliq_streaming_ops_dag.py`](stream/airflow/dags/atliq_streaming_ops_dag.py).
*   **Execution Evidence**: DAG execution screenshots located in [`stream/screenshots/`](stream/screenshots/).
*   **Architecture & Sync Write-Up**: Detailed explanation available at [`stream/documentation/writeup.md`](stream/documentation/writeup.md).

---

## 📺 Output Showcase

### Power BI Dashboard Report
![Atliq Commerce Dashboard](batch/05_bi_fabric/Atliq_Commerce_Dashboard.png)

### Fabric App Interface
![Fabric App Screenshot](batch/05_bi_fabric/Fabric_App_screenshot.png)

### Fabric App Showcase (Video)
![Fabric App Video](batch/05_bi_fabric/Fabric_App_video.gif)
