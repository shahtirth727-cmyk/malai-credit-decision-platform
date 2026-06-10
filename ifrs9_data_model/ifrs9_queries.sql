-- =============================================================================
-- IFRS 9 SAMPLE QUERIES
-- Stage Classification Logic & Provision Calculation
-- Mal.ai Credit Decision Platform
-- Author: Tirth Shah | Senior Data Engineer
-- =============================================================================


-- =============================================================================
-- QUERY 1: STAGE CLASSIFICATION ENGINE
-- Determines IFRS 9 stage for every active facility at a given reporting date.
-- Implements quantitative triggers, SICR logic, and backstop rule.
-- Run monthly as the first step in the ECL pipeline.
-- =============================================================================
CREATE OR REPLACE TABLE ifrs9.stage_classification_current AS
WITH exposure_base AS (
  -- Get current month-end exposures
  SELECT
    e.*,
    -- Origination PD (PiT) — needed for SICR delta calculation
    rp_orig.pd_lifetime                         AS pd_lifetime_at_origination,
    rp_orig.pd_12m                              AS pd_12m_at_origination,
    -- Current PD (PiT)
    rp_curr.pd_12m                              AS pd_12m_current,
    rp_curr.pd_lifetime                         AS pd_lifetime_current,
    rp_curr.pd_ttc                              AS pd_ttc_current,
    rp_curr.lgd_blended,
    rp_curr.ead_amount,
    rp_curr.parameter_id
  FROM ifrs9.credit_exposure e
  -- Current risk parameters
  LEFT JOIN ifrs9.risk_parameters rp_curr
    ON  rp_curr.exposure_id    = e.exposure_id
    AND rp_curr.reporting_date = e.reporting_date
    AND rp_curr.parameter_type = 'PIT'
    AND rp_curr.is_current     = TRUE
    AND rp_curr.macro_scenario = 'BASE'
  -- Origination risk parameters (for SICR delta)
  LEFT JOIN ifrs9.risk_parameters rp_orig
    ON  rp_orig.facility_id    = e.facility_id
    AND rp_orig.reporting_date = e.origination_date
    AND rp_orig.parameter_type = 'PIT'
    AND rp_orig.is_current     = TRUE
  WHERE e.reporting_date = CURRENT_DATE - DAY(CURRENT_DATE) + 1  -- month-end
    AND e.outstanding_balance > 0
),

sicr_flags AS (
  SELECT
    *,
    -- ── Quantitative SICR triggers ────────────────────────────────────────────
    -- Trigger 1: DPD 30-89 (quantitative backstop — IFRS 9 para 5.5.11)
    (days_past_due BETWEEN 30 AND 89)                               AS f_dpd_30_89,

    -- Trigger 2: Lifetime PD has more than doubled since origination
    (pd_lifetime_current > 2.0 * COALESCE(pd_lifetime_at_origination, pd_lifetime_current))
                                                                    AS f_pd_doubled,

    -- Trigger 3: Absolute lifetime PD increase > 300 bps (3%) since origination
    (pd_lifetime_current - COALESCE(pd_lifetime_at_origination, 0) > 0.03)
                                                                    AS f_pd_increase_300bps,

    -- ── Stage 3 triggers ──────────────────────────────────────────────────────
    -- Hard trigger: DPD >= 90 (objective evidence of impairment)
    (days_past_due >= 90)                                           AS f_dpd_90_plus,

    -- Maximum DPD in last 12 months >= 90 (persistent impairment)
    (dpd_max_12m >= 90)                                             AS f_dpd_max_90,

    -- ── PD-based Stage 2 thresholds ───────────────────────────────────────────
    -- Product-specific thresholds reflecting different risk profiles
    CASE
      WHEN product_type IN ('bnpl', 'credit_card_alt')
        THEN pd_12m_current > 0.05   -- 5% 12m PD threshold for higher-risk revolving products
      WHEN product_type IN ('murabaha_personal', 'personal_finance')
        THEN pd_12m_current > 0.03   -- 3% threshold for term products
      ELSE pd_12m_current > 0.04
    END                                                             AS f_pd_above_s2_threshold

  FROM exposure_base
),

stage_assignment AS (
  SELECT
    *,
    -- ── Stage 3: Credit-Impaired ──────────────────────────────────────────────
    CASE
      WHEN f_dpd_90_plus   THEN TRUE
      WHEN f_dpd_max_90    THEN TRUE   -- Remained Stage 3 — DPD was 90+ in last 12m
      ELSE FALSE
    END                                                             AS is_stage_3,

    -- ── Stage 2: SICR — any one trigger sufficient ────────────────────────────
    CASE
      WHEN f_dpd_30_89         THEN TRUE   -- Quantitative backstop
      WHEN f_pd_doubled        THEN TRUE   -- PD doubling SICR
      WHEN f_pd_increase_300bps THEN TRUE  -- 300bps absolute increase
      WHEN f_pd_above_s2_threshold THEN TRUE  -- PD band threshold
      ELSE FALSE
    END                                                             AS is_stage_2_pre_backstop

  FROM sicr_flags
),

final_stage AS (
  SELECT
    exposure_id,
    facility_id,
    customer_key,
    reporting_date,
    product_type,
    days_past_due,
    outstanding_balance,
    pd_12m_current,
    pd_lifetime_current,
    lgd_blended,
    ead_amount,
    parameter_id,
    f_dpd_30_89,
    f_pd_doubled,
    f_pd_increase_300bps,
    f_dpd_90_plus,
    is_stage_3,
    is_stage_2_pre_backstop,

    -- Final stage: 3 takes precedence over 2 over 1
    CASE
      WHEN is_stage_3            THEN 3
      WHEN is_stage_2_pre_backstop THEN 2
      ELSE                            1
    END                                                             AS ifrs9_stage,

    -- PD to use for ECL depends on stage
    CASE
      WHEN is_stage_3            THEN pd_lifetime_current   -- lifetime horizon
      WHEN is_stage_2_pre_backstop THEN pd_lifetime_current -- lifetime horizon
      ELSE                            pd_12m_current         -- 12-month horizon
    END                                                             AS pd_for_ecl,

    -- Backstop rule documentation
    f_dpd_30_89                                                     AS backstop_applied

  FROM stage_assignment
)

SELECT
  UUID()                                                            AS classification_id,
  f.*,
  SHA2(CONCAT_WS('|', f.facility_id, f.reporting_date, f.ifrs9_stage,
                  f.pd_for_ecl, f.lgd_blended, f.ead_amount), 256) AS classification_hash,
  CURRENT_TIMESTAMP()                                               AS created_ts
FROM final_stage f;


-- =============================================================================
-- QUERY 2: PROBABILITY-WEIGHTED ECL CALCULATION
-- Computes Expected Credit Loss across three macro scenarios.
-- Final ECL = SUM(scenario_ecl * scenario_weight) per facility.
-- =============================================================================
CREATE OR REPLACE TABLE ifrs9.provision_calculation_current AS
WITH scenario_ecl AS (
  SELECT
    sc.exposure_id,
    sc.facility_id,
    sc.customer_key,
    sc.reporting_date,
    sc.classification_id,
    sc.ifrs9_stage,
    rp.parameter_id,
    rp.macro_scenario,
    rp.macro_weight,
    rp.pd_12m                                                       AS pd_12m,
    rp.pd_lifetime                                                   AS pd_lifetime,
    rp.lgd_blended,
    rp.ead_amount,
    rp.effective_interest_rate,

    -- Discount factor: PV of ECL using effective interest rate
    -- Simplified: 1 / (1 + EIR)^(remaining_term/12) for Stage 2/3
    CASE
      WHEN sc.ifrs9_stage = 1 THEN 1.0   -- 12m ECL: no discounting for short horizon
      ELSE 1.0 / POWER(
        1 + COALESCE(rp.effective_interest_rate, 0.08),             -- default 8% if missing
        COALESCE(e.remaining_term_months, 12) / 12.0
      )
    END                                                             AS discount_factor,

    -- PD to apply: 12m for Stage 1, lifetime for Stage 2/3
    CASE
      WHEN sc.ifrs9_stage = 1 THEN rp.pd_12m
      ELSE rp.pd_lifetime
    END                                                             AS pd_applied

  FROM ifrs9.stage_classification_current sc
  JOIN ifrs9.risk_parameters rp
    ON  rp.exposure_id    = sc.exposure_id
    AND rp.reporting_date = sc.reporting_date
    AND rp.parameter_type = 'PIT'
    AND rp.is_current     = TRUE
  JOIN ifrs9.credit_exposure e
    ON  e.exposure_id     = sc.exposure_id
    AND e.reporting_date  = sc.reporting_date
),

ecl_per_scenario AS (
  SELECT
    *,
    -- Core ECL formula: PD * LGD * EAD * DF
    ROUND(pd_applied * lgd_blended * ead_amount * discount_factor, 2)
                                                                    AS ecl_gross,
    -- Scenario-weighted ECL contribution
    ROUND(pd_applied * lgd_blended * ead_amount * discount_factor * macro_weight, 2)
                                                                    AS ecl_scenario_weighted
  FROM scenario_ecl
),

ecl_aggregated AS (
  -- Sum across all macro scenarios for final probability-weighted ECL
  SELECT
    exposure_id,
    facility_id,
    customer_key,
    reporting_date,
    classification_id,
    ifrs9_stage,
    parameter_id,
    ROUND(SUM(ecl_scenario_weighted), 2)                            AS ecl_final,
    -- Keep BASE scenario values for reference
    MAX(CASE WHEN macro_scenario = 'BASE'     THEN ecl_gross END)   AS ecl_base,
    MAX(CASE WHEN macro_scenario = 'DOWNSIDE' THEN ecl_gross END)   AS ecl_downside,
    MAX(CASE WHEN macro_scenario = 'UPSIDE'   THEN ecl_gross END)   AS ecl_upside,
    MAX(ead_amount)                                                  AS ead_amount,
    MAX(pd_applied)                                                  AS pd_applied,
    MAX(lgd_blended)                                                 AS lgd_blended
  FROM ecl_per_scenario
  GROUP BY exposure_id, facility_id, customer_key, reporting_date,
           classification_id, ifrs9_stage, parameter_id
)

SELECT
  UUID()                                                            AS provision_id,
  a.*,
  ROUND(a.ecl_final / NULLIF(a.ead_amount, 0) * 100, 2)           AS coverage_ratio_pct,
  a.ecl_final                                                       AS final_provision,
  CURRENT_TIMESTAMP()                                               AS calculation_ts,
  TRUE                                                              AS is_current
FROM ecl_aggregated a;


-- =============================================================================
-- QUERY 3: STAGE TRANSITION ANALYSIS
-- Tracks migration between stages period-over-period.
-- Used for: IFRS 7 disclosures, model validation, risk trend reporting.
-- =============================================================================
WITH stage_current AS (
  SELECT facility_id, customer_key, ifrs9_stage AS stage_now,
         reporting_date AS date_now, final_provision AS ecl_now, ead_amount
  FROM ifrs9.provision_calculation_current
),
stage_prior AS (
  SELECT facility_id, ifrs9_stage AS stage_prior,
         reporting_date AS date_prior, final_provision AS ecl_prior
  FROM ifrs9.provision_calculation
  WHERE reporting_date = ADD_MONTHS(CURRENT_DATE - DAY(CURRENT_DATE) + 1, -1)
    AND is_current = TRUE
)
SELECT
  c.customer_key,
  c.facility_id,
  p.stage_prior,
  c.stage_now,
  CASE
    WHEN p.stage_prior IS NULL      THEN 'NEW_ORIGINATION'
    WHEN c.stage_now > p.stage_prior THEN 'DOWNGRADE'
    WHEN c.stage_now < p.stage_prior THEN 'UPGRADE'
    ELSE                                  'NO_CHANGE'
  END                                                               AS transition_type,
  c.ead_amount,
  ROUND(p.ecl_prior, 2)                                             AS ecl_prior_period,
  ROUND(c.ecl_now, 2)                                               AS ecl_current_period,
  ROUND(c.ecl_now - COALESCE(p.ecl_prior, 0), 2)                  AS ecl_movement,
  c.date_now                                                        AS reporting_date
FROM stage_current c
LEFT JOIN stage_prior p
  ON p.facility_id = c.facility_id
ORDER BY ABS(c.ecl_now - COALESCE(p.ecl_prior, 0)) DESC;


-- =============================================================================
-- QUERY 4: PORTFOLIO PROVISION SUMMARY — MANAGEMENT DASHBOARD
-- Aggregate view by stage, product, and vintage for risk team reporting.
-- =============================================================================
SELECT
  pc.reporting_date,
  sc.ifrs9_stage,
  e.product_type,
  DATE_TRUNC('quarter', e.origination_date)                         AS origination_quarter,

  -- Volume metrics
  COUNT(DISTINCT pc.facility_id)                                    AS facility_count,
  COUNT(DISTINCT pc.customer_key)                                   AS customer_count,

  -- Exposure
  ROUND(SUM(pc.ead_amount), 0)                                      AS total_ead_aed,
  ROUND(SUM(e.outstanding_balance), 0)                              AS total_outstanding_aed,

  -- Risk parameters (exposure-weighted averages)
  ROUND(SUM(pc.pd_applied * pc.ead_amount) / NULLIF(SUM(pc.ead_amount), 0) * 100, 3)
                                                                    AS ead_wtd_pd_pct,
  ROUND(SUM(pc.lgd_blended * pc.ead_amount) / NULLIF(SUM(pc.ead_amount), 0) * 100, 2)
                                                                    AS ead_wtd_lgd_pct,

  -- Provision
  ROUND(SUM(pc.final_provision), 0)                                 AS total_provision_aed,
  ROUND(SUM(pc.final_provision) / NULLIF(SUM(pc.ead_amount), 0) * 100, 2)
                                                                    AS coverage_ratio_pct,

  -- Delinquency
  ROUND(AVG(e.days_past_due), 1)                                    AS avg_dpd,
  COUNT(CASE WHEN e.days_past_due >= 30 THEN 1 END)                AS count_dpd_30_plus,
  COUNT(CASE WHEN e.days_past_due >= 90 THEN 1 END)                AS count_dpd_90_plus,

  CURRENT_TIMESTAMP()                                               AS report_generated_ts

FROM ifrs9.provision_calculation_current pc
JOIN ifrs9.stage_classification_current sc
  ON sc.exposure_id = pc.exposure_id
JOIN ifrs9.credit_exposure e
  ON  e.exposure_id     = pc.exposure_id
  AND e.reporting_date  = pc.reporting_date
WHERE pc.is_current = TRUE
GROUP BY pc.reporting_date, sc.ifrs9_stage, e.product_type, DATE_TRUNC('quarter', e.origination_date)
ORDER BY pc.reporting_date DESC, sc.ifrs9_stage, total_provision_aed DESC;


-- =============================================================================
-- QUERY 5: PiT vs TtC PARAMETER COMPARISON
-- Compares Point-in-Time and Through-the-Cycle PD to measure cyclicality.
-- Used for: model validation, IFRS 9 model documentation, CB submissions.
-- =============================================================================
SELECT
  rp_pit.reporting_date,
  rp_pit.facility_id,
  rp_pit.pd_scorecard_band,
  e.product_type,

  -- PiT PD (current macro conditions embedded)
  ROUND(rp_pit.pd_12m * 100, 4)                                     AS pd_12m_pit_pct,
  ROUND(rp_pit.pd_lifetime * 100, 4)                                AS pd_lifetime_pit_pct,

  -- TtC PD (cycle-neutral, long-run average)
  ROUND(rp_ttc.pd_12m * 100, 4)                                     AS pd_12m_ttc_pct,
  ROUND(rp_ttc.pd_lifetime * 100, 4)                                AS pd_lifetime_ttc_pct,

  -- Cyclicality scalar (PiT/TtC > 1 = macro deterioration; < 1 = improvement)
  ROUND(rp_pit.pd_12m / NULLIF(rp_ttc.pd_12m, 0), 4)              AS pit_ttc_ratio_12m,
  ROUND(rp_pit.pd_12m - rp_ttc.pd_12m, 6)                         AS pit_ttc_spread_12m,

  -- Flag where PiT is significantly worse than TtC (macro stress indicator)
  CASE
    WHEN rp_pit.pd_12m > 1.5 * rp_ttc.pd_12m THEN 'MACRO_STRESSED'
    WHEN rp_pit.pd_12m > 1.2 * rp_ttc.pd_12m THEN 'SLIGHTLY_ELEVATED'
    WHEN rp_pit.pd_12m < 0.8 * rp_ttc.pd_12m THEN 'MACRO_BENIGN'
    ELSE 'NEUTRAL'
  END                                                               AS macro_cycle_indicator

FROM ifrs9.risk_parameters rp_pit
JOIN ifrs9.risk_parameters rp_ttc
  ON  rp_ttc.facility_id    = rp_pit.facility_id
  AND rp_ttc.reporting_date = rp_pit.reporting_date
  AND rp_ttc.parameter_type = 'TTC'
  AND rp_ttc.is_current     = TRUE
  AND rp_ttc.macro_scenario = 'BASE'
JOIN ifrs9.credit_exposure e
  ON  e.facility_id         = rp_pit.facility_id
  AND e.reporting_date      = rp_pit.reporting_date
WHERE rp_pit.parameter_type = 'PIT'
  AND rp_pit.is_current     = TRUE
  AND rp_pit.macro_scenario = 'BASE'
  AND rp_pit.reporting_date = CURRENT_DATE - DAY(CURRENT_DATE) + 1
ORDER BY pit_ttc_ratio_12m DESC;


-- =============================================================================
-- QUERY 6: IFRS 7 PROVISION ROLL-FORWARD
-- Required disclosure: movement in loss allowance by stage for financial statements.
-- Shows opening balance, all movements, and closing balance per period.
-- =============================================================================
SELECT
  pa.reporting_date,
  sc.ifrs9_stage,
  e.product_type,

  -- Opening / Closing (AED thousands)
  ROUND(SUM(pa.opening_provision) / 1000, 1)                       AS opening_provision_k,
  ROUND(SUM(pa.new_originations) / 1000, 1)                        AS new_originations_k,
  ROUND(SUM(pa.stage_transfers_in) / 1000, 1)                      AS stage_transfers_in_k,
  ROUND(SUM(pa.stage_transfers_out) / 1000, 1)                     AS stage_transfers_out_k,
  ROUND(SUM(pa.parameter_changes) / 1000, 1)                       AS param_remeasurement_k,
  ROUND(SUM(pa.macro_overlay_change) / 1000, 1)                    AS macro_overlay_k,
  ROUND(SUM(pa.write_offs) / 1000, 1)                              AS write_offs_k,
  ROUND(SUM(pa.recoveries) / 1000, 1)                              AS recoveries_k,
  ROUND(SUM(pa.unwind_of_discount) / 1000, 1)                     AS discount_unwind_k,
  ROUND(SUM(pa.closing_provision) / 1000, 1)                       AS closing_provision_k,

  -- Reconciliation check (should be 0 or immaterial rounding)
  ROUND(SUM(pa.reconciliation_diff), 2)                             AS reconciliation_diff,

  COUNT(DISTINCT pa.facility_id)                                    AS facility_count

FROM ifrs9.provision_audit pa
JOIN ifrs9.stage_classification sc
  ON  sc.facility_id    = pa.facility_id
  AND sc.reporting_date = pa.reporting_date
JOIN ifrs9.credit_exposure e
  ON  e.facility_id     = pa.facility_id
  AND e.reporting_date  = pa.reporting_date
WHERE pa.reporting_date >= DATE_TRUNC('year', CURRENT_DATE)   -- current year YTD
GROUP BY pa.reporting_date, sc.ifrs9_stage, e.product_type
ORDER BY pa.reporting_date, sc.ifrs9_stage, e.product_type;
