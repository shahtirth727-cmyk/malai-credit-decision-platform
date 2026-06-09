# Schema Reference — Mal.ai Credit Decision Platform

**Author:** Tirth Shah | Senior Data Engineer  
**Last Updated:** June 2026

---

## Bronze Layer Schemas

### `bronze.aecb` — UAE Credit Bureau
| Column | Type | Description |
|---|---|---|
| emirates_id | STRING | UAE Emirates ID |
| full_name | STRING | Customer full name |
| date_of_birth | STRING | Date of birth YYYY-MM-DD |
| credit_score | STRING | AECB credit score (300–900) |
| outstanding_debt | STRING | Total outstanding debt in AED |
| active_loans | STRING | Number of active loan accounts |
| delinquency_flag | STRING | Active delinquency indicator |
| bureau_report_date | STRING | Date of AECB report |
| raw_payload | STRING | Original raw XML string |
| ingestion_ts | TIMESTAMP | When record was ingested |
| source_file | STRING | S3 path of source file |
| source_system | STRING | Always "AECB" |
| record_hash | STRING | SHA-256 hash of key fields |
| bronze_load_date | DATE | Partition column |

---

### `bronze.fraud` — Fraud Detection API
| Column | Type | Description |
|---|---|---|
| phone | STRING | Customer phone (match key) |
| email | STRING | Customer email (match key) |
| fraud_score | STRING | Fraud risk score 0.0–1.0 |
| risk_band | STRING | LOW / MEDIUM / HIGH / CRITICAL |
| device_fingerprint | STRING | Device identifier |
| ip_country | STRING | Country of request IP |
| scored_at | STRING | API scoring timestamp |
| ingestion_ts | TIMESTAMP | Ingestion timestamp |
| source_system | STRING | Always "FRAUD_API" |
| record_hash | STRING | SHA-256 hash |
| bronze_load_date | DATE | Partition column |

---

### `bronze.aml` — AML/PEP Screening
| Column | Type | Description |
|---|---|---|
| full_name | STRING | Customer name (match key) |
| date_of_birth | STRING | DOB (match key) |
| nationality | STRING | Nationality (ISO 3166) |
| is_pep | BOOLEAN | Politically Exposed Person flag |
| is_sanctioned | BOOLEAN | Sanctions list match |
| aml_risk_score | STRING | AML provider risk score |
| screening_id | STRING | Provider screening reference |
| screening_ts | STRING | Screening timestamp |
| provider_ref | STRING | External provider reference |
| ingestion_ts | TIMESTAMP | Ingestion timestamp |
| source_system | STRING | Always "AML_PEP" |
| record_hash | STRING | SHA-256 hash |
| bronze_load_date | DATE | Partition column |

---

### `bronze.internal` — Internal Customer DB (PostgreSQL CDC)
| Column | Type | Description |
|---|---|---|
| internal_uuid | STRING | Internal primary key (match key) |
| full_name | STRING | Customer full name |
| emirates_id | STRING | Emirates ID |
| phone | STRING | Primary phone |
| email | STRING | Primary email |
| date_of_birth | STRING | Date of birth |
| nationality | STRING | Nationality |
| kyc_status | STRING | KYC verification status |
| account_created_at | STRING | Account creation timestamp |
| cdc_operation | STRING | INSERT / UPDATE / DELETE |
| cdc_event_ts | TIMESTAMP | CDC event timestamp |
| ingestion_ts | TIMESTAMP | Ingestion timestamp |
| source_system | STRING | Always "INTERNAL_DB" |
| record_hash | STRING | SHA-256 hash |
| bronze_load_date | DATE | Partition column |

---

## Silver Layer Schemas

### `silver.unified_customer` — Key-Matched Customer
See `silver/silver_unified_customer.sql` for full DDL.

**Key fields:**
| Column | Type | Description |
|---|---|---|
| customer_key | STRING | Unified UUID (PK) |
| match_method | STRING | EMIRATES_ID_EXACT / PHONE_EMAIL_EXACT / NAME_DOB_FUZZY / UNMATCHED_QUARANTINE |
| match_confidence | DOUBLE | Score 0.0–1.0 |
| silver_record_hash | STRING | SHA-256 tamper hash |
| silver_load_date | DATE | Partition column |

---

## Gold Layer Schemas

### `gold.decision_audit` — Immutable Audit Trail (UAE CB)
| Column | Type | Description |
|---|---|---|
| decision_id | STRING | UUID (PK) |
| customer_key | STRING | Unified customer UUID |
| product_type | STRING | personal_finance / bnpl / credit_card_alt |
| decision_ts | TIMESTAMP | UTC timestamp of decision |
| decision_outcome | STRING | APPROVED / DECLINED / REFERRED / ERROR |
| model_version | STRING | Decision engine version |
| aecb_snapshot | STRING | JSON — AECB record at decision time |
| fraud_snapshot | STRING | JSON — fraud score at decision time |
| aml_snapshot | STRING | JSON — AML record at decision time |
| internal_snapshot | STRING | JSON — customer profile at decision time |
| payload_hash | STRING | SHA-256 of all fields (tamper detection) |
| is_deleted | BOOLEAN | Soft-delete only — never physically deleted |

### `gold.decision_daily_summary`
Aggregated daily metrics by product and outcome. Refreshed hourly.

### `gold.risk_band_distribution`
Credit score band breakdown by product and outcome. Refreshed daily.

### `gold.portfolio_vintage`
Weekly cohort analysis with approval rates and risk metrics.

### `gold.dq_scorecard`
Daily DQ pass rates per source system with GREEN/AMBER/RED status.

---

## Data Lineage

```
AECB (XML/SFTP)       → bronze.aecb      → silver.unified_customer → gold.decision_audit
Fraud API (REST)      → bronze.fraud     → silver.unified_customer → gold.decision_audit
AML Webhook           → bronze.aml       → silver.unified_customer → gold.decision_audit
Internal DB (CDC)     → bronze.internal  → silver.unified_customer → gold.decision_audit
                                                                    → gold.decision_daily_summary
                                                                    → gold.risk_band_distribution
                                                                    → gold.portfolio_vintage
                                                                    → gold.dq_scorecard
```

---

## UAE Central Bank Compliance

| Control | Implementation |
|---|---|
| Immutable audit | `delta.appendOnly=true` on `gold.decision_audit` |
| Tamper detection | SHA-256 `payload_hash` on every snapshot |
| Retention | Bronze: 7yr, Silver: 5yr, Gold audit: permanent |
| Encryption | SSE-KMS at rest, TLS 1.2+ in transit |
| Access control | Unity Catalog RBAC, least-privilege |
| Data residency | AWS `me-south-1` (Bahrain) |
