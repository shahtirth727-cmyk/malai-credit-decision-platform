-- portfolio_monitoring_mart.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Builds all Gold mart tables for risk team dashboards.
-- Run nightly via Airflow. Incremental merge pattern for daily summary.
-- Author: Tirth Shah
-- ─────────────────────────────────────────────────────────────────────────────


-- ─────────────────────────────────────────────────────────────────────────────
-- 1. Daily Decision Summary — Merge (incremental)
-- ─────────────────────────────────────────────────────────────────────────────
MERGE INTO gold.decision_daily_summary AS target
USING (
  SELECT
    DATE(decision_ts)                                               AS decision_date,
    product_type,
    decision_outcome,
    COUNT(*)                                                        AS total_decisions,
    COUNT(DISTINCT customer_key)                                    AS unique_customers,
    ROUND(
      100.0 * COUNT(*) / SUM(COUNT(*)) OVER (
        PARTITION BY DATE(decision_ts), product_type
      ), 2
    )                                                               AS outcome_pct,
    ROUND(AVG(CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS DOUBLE)), 1)
                                                                    AS avg_credit_score,
    ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (
      ORDER BY CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS DOUBLE)
    ), 1)                                                           AS median_credit_score,
    ROUND(AVG(CAST(GET_JSON_OBJECT(fraud_snapshot, '$.fraud_score') AS DOUBLE)), 4)
                                                                    AS avg_fraud_score,
    SUM(CASE
          WHEN GET_JSON_OBJECT(aml_snapshot, '$.is_pep') = 'true' THEN 1
          ELSE 0
        END)                                                        AS pep_decisions,
    current_timestamp()                                             AS report_generated_ts
  FROM gold.decision_audit
  WHERE DATE(decision_ts) >= CURRENT_DATE - INTERVAL 2 DAYS   -- reprocess last 2 days
    AND is_deleted = FALSE
  GROUP BY DATE(decision_ts), product_type, decision_outcome
) AS source
ON  target.decision_date    = source.decision_date
AND target.product_type     = source.product_type
AND target.decision_outcome = source.decision_outcome
WHEN MATCHED THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;


-- ─────────────────────────────────────────────────────────────────────────────
-- 2. Risk Band Distribution — Full Refresh (last 30 days)
-- ─────────────────────────────────────────────────────────────────────────────
INSERT OVERWRITE gold.risk_band_distribution
SELECT
  DATE(decision_ts)                               AS report_date,
  product_type,
  decision_outcome,
  CASE
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 500
         THEN 'Very Poor (300-499)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 600
         THEN 'Poor (500-599)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 700
         THEN 'Fair (600-699)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 800
         THEN 'Good (700-799)'
    ELSE 'Excellent (800+)'
  END                                             AS credit_band,
  COUNT(*)                                        AS decisions,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (
    PARTITION BY DATE(decision_ts), product_type, decision_outcome
  ), 2)                                           AS band_pct,
  current_timestamp()                             AS report_generated_ts
FROM gold.decision_audit
WHERE DATE(decision_ts) >= CURRENT_DATE - INTERVAL 30 DAYS
  AND is_deleted = FALSE
  AND GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') IS NOT NULL
GROUP BY
  DATE(decision_ts), product_type, decision_outcome,
  CASE
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 500 THEN 'Very Poor (300-499)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 600 THEN 'Poor (500-599)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 700 THEN 'Fair (600-699)'
    WHEN CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS INT) < 800 THEN 'Good (700-799)'
    ELSE 'Excellent (800+)'
  END;


-- ─────────────────────────────────────────────────────────────────────────────
-- 3. Portfolio Vintage — Weekly Cohort Analysis
-- ─────────────────────────────────────────────────────────────────────────────
INSERT OVERWRITE gold.portfolio_vintage
SELECT
  DATE_TRUNC('week', decision_ts)                AS cohort_week,
  product_type,
  COUNT(*)                                        AS cohort_size,
  SUM(CASE WHEN decision_outcome = 'APPROVED'  THEN 1 ELSE 0 END) AS approved_count,
  SUM(CASE WHEN decision_outcome = 'DECLINED'  THEN 1 ELSE 0 END) AS declined_count,
  SUM(CASE WHEN decision_outcome = 'REFERRED'  THEN 1 ELSE 0 END) AS referred_count,
  ROUND(100.0 * SUM(CASE WHEN decision_outcome = 'APPROVED' THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                  AS approval_rate,
  ROUND(AVG(CAST(GET_JSON_OBJECT(aecb_snapshot, '$.credit_score') AS DOUBLE)), 1)
                                                  AS avg_credit_score,
  ROUND(100.0 * SUM(CASE
    WHEN CAST(GET_JSON_OBJECT(fraud_snapshot, '$.fraud_score') AS DOUBLE) > 0.7
    THEN 1 ELSE 0 END) / COUNT(*), 2)            AS high_fraud_risk_pct,
  ROUND(100.0 * SUM(CASE
    WHEN GET_JSON_OBJECT(aml_snapshot, '$.is_pep') = 'true'
    THEN 1 ELSE 0 END) / COUNT(*), 2)            AS pep_pct,
  current_timestamp()                             AS report_generated_ts
FROM gold.decision_audit
WHERE is_deleted = FALSE
GROUP BY DATE_TRUNC('week', decision_ts), product_type
ORDER BY cohort_week DESC, product_type;
