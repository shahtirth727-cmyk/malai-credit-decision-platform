# Mal.ai — Credit Decision Data Platform

**Author:** Tirth Shah | Senior Data Engineer  
**Assessment:** Credit Decision Data Architecture & Implementation  
**Date:** June 2026

---

## 📌 Overview

This repository contains the full data engineering implementation for Mal.ai's unified credit decision platform, supporting three credit products:

- Personal Finance
- BNPL (Buy Now Pay Later)
- Credit Card Alternative

The architecture is built on **AWS + Databricks**, using a **Medallion (Bronze / Silver / Gold)** pattern with full UAE Central Bank compliance.

---

## 🏗️ Architecture

```
DATA SOURCES          BRONZE              SILVER                GOLD
─────────────         ──────────────      ──────────────────    ──────────────────
AECB (XML/SFTP)  →   bronze.aecb     →   silver.unified_   →   gold.decision_audit
Fraud API (REST) →   bronze.fraud        customer              gold.daily_summary
AML Webhook      →   bronze.aml          (key matched)         gold.risk_bands
Internal DB      →   bronze.internal                           gold.dq_scorecard
(PostgreSQL)
```

**Scale:** 10K decisions/day at launch → 100K/day within 12 months  
**Compliance:** UAE Central Bank — full audit trail, 7-year retention  

---

## 📁 Repository Structure

```
malai-credit-decision-platform/
│
├── README.md
│
├── bronze/
│   ├── bronze_aecb_ingestion.py         # AECB XML → Bronze Delta (Auto Loader)
│   ├── bronze_fraud_api_ingestion.py    # Fraud REST API → Bronze Delta
│   ├── bronze_aml_webhook_ingestion.py  # AML Webhook → Bronze Delta
│   └── bronze_internal_cdc.py          # PostgreSQL CDC → Bronze Delta
│
├── silver/
│   ├── silver_key_matching.py          # Deterministic + fuzzy customer key matching
│   └── silver_unified_customer.sql     # Silver unified customer schema
│
├── gold/
│   ├── decision_snapshot.py            # Immutable audit snapshot capture
│   ├── portfolio_monitoring_mart.sql   # Gold layer mart tables
│   └── gold_schemas.sql                # All Gold table DDL
│
├── data_quality/
│   ├── dq_rules.py                     # Must-pass + alert threshold DQ rules
│   └── dq_scorecard.sql                # Daily DQ scorecard query
│
├── orchestration/
│   └── airflow_dag.py                  # Airflow DAG for all pipeline orchestration
│
└── docs/
    └── schema_reference.md             # Full schema reference for all tables
```

---

## ⚙️ Technology Stack

| Category | Technology |
|---|---|
| Storage | AWS S3 + Delta Lake |
| Compute | Databricks (PySpark) |
| Orchestration | Apache Airflow |
| Streaming | Apache Kafka + AWS Kinesis |
| CDC | Debezium |
| Ingestion | AWS Lambda + AWS Glue |
| Governance | Databricks Unity Catalog |
| IaC | Terraform |
| CI/CD | Bitbucket Pipelines |

---

## 🚀 Getting Started

### Prerequisites
```bash
pip install pyspark==3.4.0 delta-spark==2.4.0 apache-airflow==2.7.0 boto3
```

### Environment Variables
```bash
export AWS_REGION=me-south-1
export S3_BUCKET=mal-data
export DATABRICKS_HOST=<your-databricks-host>
export DATABRICKS_TOKEN=<your-databricks-token>
export POSTGRES_HOST=<your-postgres-host>
export POSTGRES_DB=mal_internal
export FRAUD_API_URL=<fraud-provider-api-url>
export FRAUD_API_KEY=<fraud-provider-api-key>
```

### Run Bronze Ingestion
```bash
# AECB XML ingestion
spark-submit bronze/bronze_aecb_ingestion.py

# Fraud API ingestion
spark-submit bronze/bronze_fraud_api_ingestion.py
```

### Run Silver Key Matching
```bash
spark-submit silver/silver_key_matching.py
```

---

## 🔒 UAE Central Bank Compliance

| Requirement | Implementation |
|---|---|
| Immutable audit trail | `delta.appendOnly=true` on decision_audit table |
| Tamper detection | SHA-256 hash on every decision snapshot |
| Data retention | Bronze: 7 years, Silver: 5 years |
| Access control | Unity Catalog RBAC, least-privilege |
| Data residency | AWS `me-south-1` (Bahrain) |
| Encryption | SSE-KMS at rest, TLS 1.2+ in transit |

---

## 📊 Data Quality

- **8 must-pass blocking rules** (DQ-001 to DQ-008)
- **6 alert threshold rules** with Slack/PagerDuty integration
- Daily DQ scorecard with GREEN / AMBER / RED status

---

## 👤 Author

**Tirth Shah**  
Senior Data Engineer | JPMorgan Chase & Co.  
📧 tirthshah93@gmail.com  
🔗 [linkedin.com/in/tirthshah95](https://linkedin.com/in/tirthshah95)
