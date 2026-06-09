-- dq_scorecard.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Daily Data Quality Scorecard for the Mal.ai Credit Decision Platform.
-- Produces a GREEN / AMBER / RED status per source system per day.
-- Author: Tirth Shah
-- ─────────────────────────────────────────────────────────────────────────────

-- ─────────────────────────────────────────────────────────────────────────────
-- Daily DQ Scorecard (run against Silver unified_customer)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE gold.dq_scorecard AS
WITH base AS (
  SELECT *
  FROM silver.unified_customer
  WHERE silver_load_date = CURRENT_DATE
),
dq_checks AS (
  SELECT
    CURRENT_DATE                                                        AS report_date,
    'ALL_SOURCES'                                                       AS source_system,
    COUNT(*)                                                            AS total_records,

    -- DQ-001: Emirates ID null check
    SUM(CASE WHEN emirates_id IS NULL THEN 1 ELSE 0 END)               AS null_emirates_id,

    -- DQ-002: Emirates ID format check
    SUM(CASE
          WHEN emirates_id IS NOT NULL
           AND NOT REGEXP_LIKE(emirates_id, '^784-[0-9]{4}-[0-9]{7}-[0-9]{1}$')
          THEN 1 ELSE 0
        END)                                                            AS invalid_emirates_format,

    -- DQ-003: Credit score range
    SUM(CASE
          WHEN credit_score IS NOT NULL
           AND (CAST(credit_score AS INT) < 300
             OR CAST(credit_score AS INT) > 900)
          THEN 1 ELSE 0
        END)                                                            AS invalid_credit_score,

    -- DQ-004: Fraud score range
    SUM(CASE
          WHEN fraud_score IS NOT NULL
           AND (CAST(fraud_score AS DOUBLE) < 0.0
             OR CAST(fraud_score AS DOUBLE) > 1.0)
          THEN 1 ELSE 0
        END)                                                            AS invalid_fraud_score,

    -- DQ-006: Age validation (18-100)
    SUM(CASE
          WHEN date_of_birth IS NOT NULL
           AND (DATEDIFF(CURRENT_DATE, TO_DATE(date_of_birth, 'yyyy-MM-dd')) / 365.25 < 18
             OR DATEDIFF(CURRENT_DATE, TO_DATE(date_of_birth, 'yyyy-MM-dd')) / 365.25 > 100)
          THEN 1 ELSE 0
        END)                                                            AS invalid_age,

    -- DQ-007: Unmatched records
    SUM(CASE WHEN match_method = 'UNMATCHED_QUARANTINE' THEN 1 ELSE 0 END)
                                                                        AS unmatched_records,

    -- DQ-A02: Low confidence matches
    SUM(CASE WHEN match_confidence < 0.85 THEN 1 ELSE 0 END)           AS low_confidence_matches,

    -- DQ-008: Duplicate hashes
    COUNT(*) - COUNT(DISTINCT silver_record_hash)                       AS duplicate_hashes,

    -- Overall DQ pass rate (all critical rules)
    ROUND(
      100.0 * SUM(CASE
        WHEN (emirates_id IS NOT NULL)
         AND (credit_score IS NULL OR CAST(credit_score AS INT) BETWEEN 300 AND 900)
         AND (fraud_score IS NULL  OR CAST(fraud_score AS DOUBLE) BETWEEN 0.0 AND 1.0)
         AND (match_method != 'UNMATCHED_QUARANTINE')
         AND (match_confidence >= 0.85)
        THEN 1 ELSE 0
      END) / NULLIF(COUNT(*), 0),
    2)                                                                  AS dq_pass_rate_pct,

    -- Match rate (Silver)
    ROUND(
      100.0 * SUM(CASE WHEN match_method != 'UNMATCHED_QUARANTINE' THEN 1 ELSE 0 END)
      / NULLIF(COUNT(*), 0),
    2)                                                                  AS match_rate_pct

  FROM base
),
scored AS (
  SELECT *,
    CASE
      WHEN dq_pass_rate_pct >= 98 THEN 'GREEN'
      WHEN dq_pass_rate_pct >= 95 THEN 'AMBER'
      ELSE 'RED'
    END                                                                 AS dq_status,
    CASE
      WHEN match_rate_pct >= 95 THEN 'GREEN'
      WHEN match_rate_pct >= 90 THEN 'AMBER'
      ELSE 'RED'
    END                                                                 AS match_rate_status,
    current_timestamp()                                                 AS report_generated_ts
  FROM dq_checks
)
SELECT * FROM scored;


-- ─────────────────────────────────────────────────────────────────────────────
-- DQ Rule Breach Summary — for Slack / dashboard alerts
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
  report_date,
  dq_status,
  dq_pass_rate_pct,
  match_rate_pct,
  match_rate_status,
  total_records,
  null_emirates_id,
  invalid_credit_score,
  invalid_fraud_score,
  unmatched_records,
  low_confidence_matches,
  duplicate_hashes,
  CASE WHEN dq_status = 'RED'   THEN '🔴 CRITICAL — pipeline review required'
       WHEN dq_status = 'AMBER' THEN '🟡 WARNING  — monitor closely'
       ELSE '✅ HEALTHY — all checks passing'
  END                                                                   AS alert_message
FROM gold.dq_scorecard
WHERE report_date = CURRENT_DATE;
