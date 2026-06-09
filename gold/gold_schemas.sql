-- gold_schemas.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- DDL for all Gold layer tables in the Mal.ai Credit Decision Platform.
-- Author: Tirth Shah
-- ─────────────────────────────────────────────────────────────────────────────


-- ─────────────────────────────────────────────────────────────────────────────
-- 1. Decision Audit Table (UAE Central Bank Compliance)
--    Immutable, append-only, tamper-evident
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.decision_audit (
  decision_id           STRING    NOT NULL  COMMENT 'Globally unique decision UUID (PK)',
  customer_key          STRING    NOT NULL  COMMENT 'Unified customer UUID from Silver',
  product_type          STRING    NOT NULL  COMMENT 'personal_finance | bnpl | credit_card_alt',
  decision_ts           TIMESTAMP NOT NULL  COMMENT 'UTC timestamp of decision (immutable)',
  decision_outcome      STRING    NOT NULL  COMMENT 'APPROVED | DECLINED | REFERRED | ERROR',
  model_version         STRING              COMMENT 'Decision engine version for reproducibility',
  decision_rationale    STRING              COMMENT 'Human-readable reason for decision',
  aecb_snapshot         STRING              COMMENT 'JSON: full AECB record at decision time',
  fraud_snapshot        STRING              COMMENT 'JSON: full fraud score at decision time',
  aml_snapshot          STRING              COMMENT 'JSON: full AML/PEP record at decision time',
  internal_snapshot     STRING              COMMENT 'JSON: full customer profile at decision time',
  payload_hash          STRING    NOT NULL  COMMENT 'SHA-256 hash of all snapshot fields (tamper detection)',
  created_by            STRING              COMMENT 'Service or user that triggered the decision',
  is_deleted            BOOLEAN   DEFAULT FALSE  COMMENT 'Soft-delete only — records never physically removed',
  snapshot_ts           STRING              COMMENT 'ISO timestamp of snapshot creation'
)
USING DELTA
LOCATION 's3://mal-data/gold/delta/decision_audit/'
TBLPROPERTIES (
  'delta.appendOnly'    = 'true',
  'delta.enableChangeDataFeed' = 'false',
  'quality'             = 'gold',
  'compliance'          = 'UAE_CB',
  'retention_years'     = 'permanent'
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 2. Daily Decision Summary (Risk Dashboard)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.decision_daily_summary (
  decision_date         DATE      NOT NULL,
  product_type          STRING    NOT NULL,
  decision_outcome      STRING    NOT NULL,
  total_decisions       BIGINT,
  unique_customers      BIGINT,
  outcome_pct           DOUBLE    COMMENT 'Percentage of total decisions for this date+product',
  avg_credit_score      DOUBLE,
  median_credit_score   DOUBLE,
  avg_fraud_score       DOUBLE,
  pep_decisions         BIGINT    COMMENT 'Decisions involving PEP-flagged customers',
  report_generated_ts   TIMESTAMP DEFAULT current_timestamp()
)
USING DELTA
PARTITIONED BY (decision_date)
LOCATION 's3://mal-data/gold/delta/decision_daily_summary/'
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'quality'   = 'gold',
  'refresh'   = 'hourly'
);


-- ─────────────────────────────────────────────────────────────────────────────
-- 3. Risk Band Distribution
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.risk_band_distribution (
  report_date           DATE      NOT NULL,
  product_type          STRING    NOT NULL,
  decision_outcome      STRING    NOT NULL,
  credit_band           STRING    NOT NULL  COMMENT 'Very Poor | Poor | Fair | Good | Excellent',
  decisions             BIGINT,
  band_pct              DOUBLE    COMMENT 'Percentage within product+outcome bucket',
  report_generated_ts   TIMESTAMP DEFAULT current_timestamp()
)
USING DELTA
PARTITIONED BY (report_date)
LOCATION 's3://mal-data/gold/delta/risk_band_distribution/'
TBLPROPERTIES ('quality' = 'gold', 'refresh' = 'daily');


-- ─────────────────────────────────────────────────────────────────────────────
-- 4. DQ Scorecard
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.dq_scorecard (
  report_date           DATE      NOT NULL,
  source_system         STRING    NOT NULL,
  total_records         BIGINT,
  null_emirates_id      BIGINT,
  invalid_credit_score  BIGINT,
  invalid_fraud_score   BIGINT,
  low_confidence_matches BIGINT,
  unmatched_records     BIGINT,
  dq_pass_rate_pct      DOUBLE,
  dq_status             STRING    COMMENT 'GREEN | AMBER | RED',
  report_generated_ts   TIMESTAMP DEFAULT current_timestamp()
)
USING DELTA
PARTITIONED BY (report_date)
LOCATION 's3://mal-data/gold/delta/dq_scorecard/'
TBLPROPERTIES ('quality' = 'gold', 'refresh' = 'daily');


-- ─────────────────────────────────────────────────────────────────────────────
-- 5. Portfolio Vintage (Cohort Analysis)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.portfolio_vintage (
  cohort_week           DATE      NOT NULL  COMMENT 'Week of first decision',
  product_type          STRING    NOT NULL,
  cohort_size           BIGINT,
  approved_count        BIGINT,
  declined_count        BIGINT,
  referred_count        BIGINT,
  approval_rate         DOUBLE,
  avg_credit_score      DOUBLE,
  high_fraud_risk_pct   DOUBLE    COMMENT 'Pct of cohort with fraud_score > 0.7',
  pep_pct               DOUBLE    COMMENT 'Pct of cohort with is_pep = true',
  report_generated_ts   TIMESTAMP DEFAULT current_timestamp()
)
USING DELTA
PARTITIONED BY (cohort_week)
LOCATION 's3://mal-data/gold/delta/portfolio_vintage/'
TBLPROPERTIES ('quality' = 'gold', 'refresh' = 'weekly');
