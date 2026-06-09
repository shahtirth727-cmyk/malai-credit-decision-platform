-- silver_unified_customer.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Silver layer unified customer schema.
-- Holds one record per customer per source pair after key matching.
-- Author: Tirth Shah
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS silver.unified_customer (

  -- ── Identity & Matching ────────────────────────────────────────────────────
  customer_key          STRING      NOT NULL COMMENT 'Unified UUID from Internal DB after matching',
  internal_uuid         STRING               COMMENT 'Source key from Internal PostgreSQL',
  emirates_id           STRING               COMMENT 'UAE Emirates ID (from AECB)',
  match_method          STRING      NOT NULL COMMENT 'EMIRATES_ID_EXACT | PHONE_EMAIL_EXACT | NAME_DOB_FUZZY | UNMATCHED_QUARANTINE',
  match_confidence      DOUBLE      NOT NULL COMMENT 'Match confidence score 0.0-1.0',
  match_source_pair     STRING               COMMENT 'Source pair used for matching e.g. AECB-INTERNAL',

  -- ── Demographics ──────────────────────────────────────────────────────────
  full_name             STRING               COMMENT 'Customer full name (from Internal DB)',
  date_of_birth         STRING               COMMENT 'Date of birth YYYY-MM-DD',
  phone                 STRING               COMMENT 'Primary phone (UAE format)',
  email                 STRING               COMMENT 'Primary email address',
  nationality           STRING               COMMENT 'Nationality (ISO 3166)',
  kyc_status            STRING               COMMENT 'KYC verification status',

  -- ── AECB Credit Bureau ────────────────────────────────────────────────────
  credit_score          STRING               COMMENT 'AECB credit score (300-900)',
  outstanding_debt      STRING               COMMENT 'Total outstanding debt in AED',
  delinquency_flag      STRING               COMMENT 'Active delinquency indicator',

  -- ── Fraud Provider ────────────────────────────────────────────────────────
  fraud_score           STRING               COMMENT 'Fraud risk score 0.0-1.0',
  risk_band             STRING               COMMENT 'Fraud risk band: LOW | MEDIUM | HIGH | CRITICAL',

  -- ── AML / PEP Screening ───────────────────────────────────────────────────
  is_pep                BOOLEAN              COMMENT 'Politically Exposed Person flag',
  is_sanctioned         BOOLEAN              COMMENT 'Sanctions list match flag',
  aml_risk_score        STRING               COMMENT 'AML risk score from provider',

  -- ── DQ Metadata ───────────────────────────────────────────────────────────
  dq_pass               BOOLEAN              COMMENT 'Did record pass all must-pass DQ rules',
  dq_failure_reasons    ARRAY<STRING>        COMMENT 'List of DQ rule failures if any',

  -- ── Audit Metadata ────────────────────────────────────────────────────────
  silver_record_hash    STRING               COMMENT 'SHA-256 hash of key fields',
  silver_load_ts        TIMESTAMP            COMMENT 'When this record was loaded to Silver',
  silver_load_date      DATE                 COMMENT 'Partition column: load date'

)
USING DELTA
PARTITIONED BY (silver_load_date)
LOCATION 's3://mal-data/silver/delta/unified_customer/'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'         = 'true',
  'delta.autoOptimize.optimizeWrite'   = 'true',
  'delta.autoOptimize.autoCompact'     = 'true',
  'delta.dataSkippingNumIndexedCols'   = '10',
  'quality'                            = 'silver',
  'owner'                              = 'data-engineering',
  'pii'                                = 'true'
);


-- ─────────────────────────────────────────────────────────────────────────────
-- Quarantine table — unmatched records pending manual review
-- ─────────────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS silver.quarantine (
  source_system         STRING      NOT NULL,
  raw_record            STRING               COMMENT 'Original Bronze record JSON',
  match_method          STRING      DEFAULT 'UNMATCHED_QUARANTINE',
  match_confidence      DOUBLE      DEFAULT 0.0,
  failure_reason        STRING,
  reviewed              BOOLEAN     DEFAULT FALSE,
  reviewed_by           STRING,
  reviewed_at           TIMESTAMP,
  quarantine_ts         TIMESTAMP   DEFAULT current_timestamp(),
  quarantine_date       DATE
)
USING DELTA
PARTITIONED BY (quarantine_date)
LOCATION 's3://mal-data/silver/delta/quarantine/'
TBLPROPERTIES (
  'quality' = 'quarantine',
  'owner'   = 'data-engineering'
);
