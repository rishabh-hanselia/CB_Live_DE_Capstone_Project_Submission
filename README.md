# AtliQ Commerce End-to-End Enterprise Data Platform (Consolidated)

[![CI Data Pipeline & dbt Validation](https://github.com/rishabh-hanselia/CB_live_DE_Capstone_atliq_gold/actions/workflows/ci.yml/badge.svg)](https://github.com/rishabh-hanselia/CB_live_DE_Capstone_atliq_gold/actions)
[![Airflow Pipeline Status](https://img.shields.io/badge/Airflow-Scheduled%20DAGs-blue?logo=apacheairflow)](https://airflow.apache.org/)
![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-Ingestion-blue?logo=microsoftazure)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Confluent%20Cloud-black?logo=apachekafka)
![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-Unity%20Catalog%20%7C%20Delta-orange?logo=databricks)
![dbt-databricks](https://img.shields.io/badge/dbt--databricks-1.12-FF694B?logo=dbt)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-DirectQuery-blueviolet?logo=powerbi)

An enterprise-grade, dual-lane (Batch & Speed) analytical data platform built for **AtliQ Commerce**. This repository consolidates both Phase 1 (Batch Pipeline) and Phase 2 (Streaming Pipeline).

- **Phase 1 (Batch)**: Seamlessly transitions daily retail transaction data from an operational Azure SQL Database (OLTP) into an analytical lakehouse on Azure Databricks (OLAP) using Delta Lake and Unity Catalog, with executive business intelligence delivered through Microsoft Fabric & Power BI.
- **Phase 2 (Stream)**: A real-time speed lane that continuously streams live operational data (order events) via Apache Kafka into a Databricks Structured Streaming pipeline using the Medallion Architecture, orchestrated with Apache Airflow for periodic maintenance.

---

## 🏗️ End-to-End Architecture

This consolidated project features two primary architectures operating in parallel:

### Phase 1: Batch Operational Layer
- **Source**: Azure SQL Database (OLTP).
- **Ingestion**: Azure Data Factory incremental batch extract.
- **Lakehouse**: Bronze to Gold Medallion architecture using PySpark and dbt.
- **BI**: Microsoft Fabric / Power BI Dashboard.

### Phase 2: Speed Lane (Streaming) Layer
- **Source**: Live transactional events (Python Producer Simulator).
- **Transport**: Confluent Cloud Apache Kafka.
- **Processing**: Databricks Structured Streaming (Bronze, Silver, Gold).
- **Orchestration**: Apache Airflow Scheduled Ops.

---

## 📁 Repository Structure

```text
.
├── batch/                           # Phase 1: Batch Processing Pipeline
│   ├── .github/workflows/           # CI workflow (dbt compilation & quality tests)
│   ├── 01_source_oltp/              # Source OLTP schema, watermarking & transaction simulator
│   ├── 02_ingestion_adf/            # Metadata-driven ADF orchestration
│   ├── 03_silver_databricks/        # Bronze to Silver transformations
│   ├── 04_gold_dbt/                 # Silver to Gold dbt modeling
│   ├── 05_bi_fabric/                # Reporting and dashboards
│   └── docs/                        # Phase 1 documentation deliverables
│
├── stream/                          # Phase 2: Speed Lane Processing Pipeline
│   ├── airflow/dags/                # Hourly Airflow DAG for streaming operations
│   ├── databricks/                  # PySpark Notebook for Structured Streaming
│   ├── documentation/               # Phase 2 architectural write-up
│   ├── producer/                    # Python Kafka Producer simulating live events
│   └── screenshots/                 # Phase 2 execution evidence
│
└── README.md                        # Consolidated Platform documentation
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

*   **Batch Architecture & Sync Write-Up**: [`batch/docs/architecture_writeup.md`](batch/docs/architecture_writeup.md)
*   **Stream Architecture Write-Up**: [`stream/documentation/writeup.md`](stream/documentation/writeup.md)
*   **ADF Ingestion Pipeline**: [`batch/02_ingestion_adf/pipelines/pl_atliq_master_ingestion.json`](batch/02_ingestion_adf/pipelines/pl_atliq_master_ingestion.json)
*   **Kafka Producer**: [`stream/producer/order_event_producer.py`](stream/producer/order_event_producer.py)
*   **Airflow Operations DAG**: [`stream/airflow/dags/atliq_streaming_ops_dag.py`](stream/airflow/dags/atliq_streaming_ops_dag.py)
*   **Fabric Dashboard & App**: [`batch/05_bi_fabric/`](batch/05_bi_fabric/)

---

## 📺 Output Showcase

### Power BI Dashboard Report
![Atliq Commerce Dashboard](batch/05_bi_fabric/Atliq_Commerce_Dashboard.png)

### Fabric App Interface
![Fabric App Screenshot](batch/05_bi_fabric/Fabric_App_screenshot.png)

### Fabric App Showcase (Video)
![Fabric App Video](batch/05_bi_fabric/Fabric_App_video.gif)
