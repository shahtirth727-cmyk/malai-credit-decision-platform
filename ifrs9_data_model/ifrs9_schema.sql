-- =============================================================================
-- IFRS 9 CREDIT LOSS PROVISIONING DATA MODEL
-- Mal.ai Credit Decision Platform
-- Author: Tirth Shah | Senior Data Engineer
-- =============================================================================
-- Design Overview:
--   Three-layer model aligned with the existing Medallion architecture:
--   1. credit_exposure         — point-in-time snapshot per facility per reporting date
--   2. risk_parameters         — PD / LGD / EAD with versioning (PiT vs TtC)
--   3. stage_classification    — Stage 1/2/3 with transition audit trail
--   4. provision_calculation   — ECL computation with full lineage
--   5. provision_audit         — immutable history of every provision change
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. CREDIT EXPOSURE
--    One row per facility per reporting_date (monthly snapshot).
--    Links back to gold.decision_audit via decision_id.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ifrs9.credit_exposure (

  -- Identity
  exposure_id           STRING    NOT NULL  COMMENT 'Unique exposure record UUID (PK)',
  facility_id           STRING    NOT NULL  COMMENT 'Unique credit facility identifier',
  customer_key          STRING    NOT NULL  COMMENT 'Unified customer UUID from silver.unified_customer',
  decision_id           STRING              COMMENT 'Originating decision from gold.decision_audit',
  product_type          STRING    NOT NULL  COMMENT 'personal_finance | bnpl | credit_card_alt | murabaha_personal | ijara_auto',
  reporting_date        DATE      NOT NULL  COMMENT 'Month-end reporting date (partition key)',

  -- Exposure amounts (AED)
  outstanding_balance   DOUBLE    NOT NULL  COMMENT 'Current outstanding principal balance (AED)',
  committed_limit       DOUBLE              COMMENT 'Total approved credit limit (AED)',
  undrawn_commitment    DOUBLE              COMMENT 'Unused portion of committed limit (AED)',
  accrued_interest      DOUBLE    DEFAULT 0 COMMENT 'Interest/profit accrued but not yet received',
  off_balance_exposure  DOUBLE    DEFAULT 0 COMMENT 'Guarantees, letters of credit (AED)',

  -- Facility terms
  origination_date      DATE                COMMENT 'Date facility was first drawn',
  maturity_date         DATE                COMMENT 'Contractual maturity date',
  original_term_months  INT                 COMMENT 'Original facility term in months',
  remaining_term_months INT                 COMMENT 'Months remaining to maturity at reporting_date',
  contractual_rate      DOUBLE              COMMENT 'Contractual interest/profit rate (annualised %)',
  effective_interest_rate DOUBLE            COMMENT 'EIR for amortised cost calculation',

  -- Delinquency
  days_past_due         INT       DEFAULT 0 COMMENT 'Days past due at reporting_date',
  dpd_max_12m           INT       DEFAULT 0 COMMENT 'Maximum DPD observed in past 12 months',
  missed_payments_count INT       DEFAULT 0 COMMENT 'Number of missed payment instalments',
  last_payment_date     DATE                COMMENT 'Date of most recent payment received',
  last_payment_amount   DOUBLE              COMMENT 'Amount of most recent payment (AED)',

  -- Collateral
  collateral_type       STRING              COMMENT 'PROPERTY | VEHICLE | CASH | NONE',
  collateral_value      DOUBLE    DEFAULT 0 COMMENT 'Current market value of collateral (AED)',
  collateral_haircut    DOUBLE    DEFAULT 0 COMMENT 'Regulatory haircut applied to collateral value',
  net_collateral_value  DOUBLE    DEFAULT 0 COMMENT 'collateral_value * (1 - collateral_haircut)',

  -- Audit metadata
  source_system         STRING    DEFAULT 'CORE_BANKING' COMMENT 'Source of exposure data',
  record_hash           STRING              COMMENT 'SHA-256 of key exposure fields',
  created_ts            TIMESTAMP DEFAULT current_timestamp(),
  updated_ts            TIMESTAMP DEFAULT current_timestamp()

)
USING DELTA
PARTITIONED BY (reporting_date, product_type)
LOCATION 's3://mal-data/ifrs9/delta/credit_exposure/'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'       = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true',
  'quality'                          = 'ifrs9',
  'owner'                            = 'risk-analytics'
);


-- -----------------------------------------------------------------------------
-- 2. RISK PARAMETERS (PD / LGD / EAD)
--    Versioned table — each row is a specific model run producing parameters
--    for a given facility on a given reporting date.
--    Supports both Point-in-Time (PiT) and Through-the-Cycle (TtC) approaches.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ifrs9.risk_parameters (

  -- Identity
  parameter_id          STRING    NOT NULL  COMMENT 'Unique parameter record UUID (PK)',
  exposure_id           STRING    NOT NULL  COMMENT 'FK → ifrs9.credit_exposure.exposure_id',
  facility_id           STRING    NOT NULL  COMMENT 'Credit facility identifier',
  customer_key          STRING    NOT NULL  COMMENT 'Unified customer UUID',
  reporting_date        DATE      NOT NULL  COMMENT 'Reporting date these parameters apply to',
  model_version         STRING    NOT NULL  COMMENT 'Risk model version (e.g. PD_MODEL_v2.1)',
  parameter_type        STRING    NOT NULL  COMMENT 'PIT (Point-in-Time) | TTC (Through-the-Cycle)',
  is_current            BOOLEAN   DEFAULT TRUE COMMENT 'TRUE = active parameters; FALSE = superseded',

  -- Probability of Default (PD)
  pd_12m                DOUBLE    NOT NULL  COMMENT '12-month PD (Stage 1 ECL horizon) — 0.0 to 1.0',
  pd_lifetime           DOUBLE    NOT NULL  COMMENT 'Lifetime PD (Stage 2/3 ECL horizon) — 0.0 to 1.0',
  pd_model_score        DOUBLE              COMMENT 'Raw model score before PD calibration',
  pd_scorecard_band     STRING              COMMENT 'A | B | C | D | E | F (internal rating band)',
  pd_ttc                DOUBLE              COMMENT 'Through-the-cycle PD (cycle-neutral baseline)',
  pd_pit_scalar         DOUBLE    DEFAULT 1 COMMENT 'Macroeconomic scalar applied to TtC PD to get PiT PD',

  -- Loss Given Default (LGD)
  lgd_secured           DOUBLE              COMMENT 'LGD for secured portion (0.0 to 1.0)',
  lgd_unsecured         DOUBLE              COMMENT 'LGD for unsecured portion (0.0 to 1.0)',
  lgd_blended           DOUBLE    NOT NULL  COMMENT 'Blended LGD (weighted by secured/unsecured split)',
  lgd_cure_rate         DOUBLE              COMMENT 'Probability of cure before default crystallises',
  recovery_rate         DOUBLE              COMMENT '1 - LGD (expected recovery % of exposure)',
  time_to_recovery_yrs  DOUBLE              COMMENT 'Expected years from default to final recovery',

  -- Exposure at Default (EAD)
  ead_amount            DOUBLE    NOT NULL  COMMENT 'Modelled EAD in AED at time of default',
  ccf                   DOUBLE    DEFAULT 0 COMMENT 'Credit Conversion Factor for off-balance exposures',
  ead_undrawn           DOUBLE    DEFAULT 0 COMMENT 'EAD contribution from undrawn commitments: CCF * undrawn',

  -- Macroeconomic overlay
  macro_scenario        STRING    DEFAULT 'BASE' COMMENT 'BASE | UPSIDE | DOWNSIDE | SEVERE_DOWNSIDE',
  macro_weight          DOUBLE    DEFAULT 1.0   COMMENT 'Probability weight assigned to this scenario',
  gdp_growth_assumption DOUBLE              COMMENT 'GDP growth rate assumption used in this scenario (%)',
  unemployment_assumption DOUBLE            COMMENT 'Unemployment rate assumption used (%)',

  -- Audit metadata
  model_run_ts          TIMESTAMP           COMMENT 'When this model run was executed',
  created_ts            TIMESTAMP DEFAULT current_timestamp(),
  superseded_ts         TIMESTAMP           COMMENT 'When this record was superseded by a newer version'

)
USING DELTA
PARTITIONED BY (reporting_date, parameter_type)
LOCATION 's3://mal-data/ifrs9/delta/risk_parameters/'
TBLPROPERTIES (
  'delta.appendOnly'   = 'false',   -- parameters can be superseded (is_current flag)
  'quality'            = 'ifrs9',
  'owner'              = 'risk-analytics'
);


-- -----------------------------------------------------------------------------
-- 3. STAGE CLASSIFICATION
--    Records the IFRS 9 stage assignment for each facility at each reporting date.
--    Every stage transition is written as a new row (full history preserved).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ifrs9.stage_classification (

  -- Identity
  classification_id     STRING    NOT NULL  COMMENT 'Unique classification record UUID (PK)',
  exposure_id           STRING    NOT NULL  COMMENT 'FK → ifrs9.credit_exposure',
  facility_id           STRING    NOT NULL  COMMENT 'Credit facility identifier',
  customer_key          STRING    NOT NULL  COMMENT 'Unified customer UUID',
  reporting_date        DATE      NOT NULL  COMMENT 'Reporting date of this classification',

  -- Stage assignment
  ifrs9_stage           INT       NOT NULL  COMMENT '1 = Performing | 2 = SICR | 3 = Credit-Impaired',
  previous_stage        INT                 COMMENT 'Stage at prior reporting date (NULL if new facility)',
  is_stage_transition   BOOLEAN   DEFAULT FALSE COMMENT 'TRUE if stage changed from prior period',
  transition_direction  STRING              COMMENT 'UPGRADE | DOWNGRADE | NO_CHANGE | NEW_FACILITY',

  -- Stage 1 criteria
  s1_dpd_30_or_less     BOOLEAN             COMMENT 'DPD <= 30 (Stage 1 indicator)',
  s1_pd_below_threshold BOOLEAN             COMMENT 'PD within acceptable band for Stage 1',
  s1_no_sicr_indicators BOOLEAN             COMMENT 'No significant increase in credit risk detected',

  -- Stage 2 — SICR (Significant Increase in Credit Risk) triggers
  s2_dpd_30_to_89       BOOLEAN   DEFAULT FALSE COMMENT 'DPD 30-89 (SICR quantitative trigger)',
  s2_pd_doubled         BOOLEAN   DEFAULT FALSE COMMENT 'Lifetime PD more than doubled since origination',
  s2_pd_increase_300bps BOOLEAN   DEFAULT FALSE COMMENT 'Absolute PD increase > 3% since origination',
  s2_watchlist_flag     BOOLEAN   DEFAULT FALSE COMMENT 'Facility placed on internal watchlist',
  s2_restructured_flag  BOOLEAN   DEFAULT FALSE COMMENT 'Facility has been restructured / forborne',
  s2_macro_overlay      BOOLEAN   DEFAULT FALSE COMMENT 'Macro deterioration overlay applied by risk team',
  s2_qualitative_flag   BOOLEAN   DEFAULT FALSE COMMENT 'Qualitative override applied (with documented reason)',
  s2_qualitative_reason STRING              COMMENT 'Free-text reason for qualitative Stage 2 override',

  -- Stage 3 — Credit impairment triggers
  s3_dpd_90_plus        BOOLEAN   DEFAULT FALSE COMMENT 'DPD >= 90 (objective evidence of impairment)',
  s3_default_flag       BOOLEAN   DEFAULT FALSE COMMENT 'Default event triggered (per regulatory definition)',
  s3_unlikely_to_pay    BOOLEAN   DEFAULT FALSE COMMENT 'Unlikely-to-pay indicator raised by credit team',
  s3_bankruptcy_flag    BOOLEAN   DEFAULT FALSE COMMENT 'Customer insolvency / bankruptcy proceedings',
  s3_write_off_flag     BOOLEAN   DEFAULT FALSE COMMENT 'Partial or full write-off applied',

  -- Backstop rule (IFRS 9 para 5.5.11)
  backstop_applied      BOOLEAN   DEFAULT FALSE COMMENT 'Backstop rule applied: DPD>30 presumption of SICR',
  backstop_rebutted     BOOLEAN   DEFAULT FALSE COMMENT 'TRUE if backstop presumption was rebutted with evidence',
  backstop_rebuttal_reason STRING             COMMENT 'Documented reason for rebutting backstop',

  -- Classification confidence & override
  classification_method STRING    DEFAULT 'MODEL' COMMENT 'MODEL | OVERRIDE | REGULATORY_FLOOR',
  override_by           STRING              COMMENT 'User ID of risk analyst who applied override',
  override_ts           TIMESTAMP           COMMENT 'Timestamp of manual override',
  override_reason       STRING              COMMENT 'Documented reason for manual stage override',

  -- Audit metadata
  classified_by_model   STRING              COMMENT 'Classification model version',
  classification_hash   STRING              COMMENT 'SHA-256 of stage + triggers + facility_id + reporting_date',
  created_ts            TIMESTAMP DEFAULT current_timestamp()

)
USING DELTA
PARTITIONED BY (reporting_date)
LOCATION 's3://mal-data/ifrs9/delta/stage_classification/'
TBLPROPERTIES (
  'delta.appendOnly'   = 'true',   -- immutable: transitions are new rows, never updates
  'quality'            = 'ifrs9',
  'owner'              = 'risk-analytics',
  'compliance'         = 'IFRS9_IAS39'
);


-- -----------------------------------------------------------------------------
-- 4. PROVISION CALCULATION (ECL)
--    Expected Credit Loss computed per facility per reporting date.
--    Supports multiple macro scenarios and probability-weighted ECL.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ifrs9.provision_calculation (

  -- Identity
  provision_id          STRING    NOT NULL  COMMENT 'Unique provision record UUID (PK)',
  exposure_id           STRING    NOT NULL  COMMENT 'FK → ifrs9.credit_exposure',
  facility_id           STRING    NOT NULL  COMMENT 'Credit facility identifier',
  customer_key          STRING    NOT NULL  COMMENT 'Unified customer UUID',
  reporting_date        DATE      NOT NULL  COMMENT 'Reporting date of this provision',
  parameter_id          STRING    NOT NULL  COMMENT 'FK → ifrs9.risk_parameters',
  classification_id     STRING    NOT NULL  COMMENT 'FK → ifrs9.stage_classification',

  -- Inputs (denormalised for audit completeness)
  ifrs9_stage           INT       NOT NULL,
  pd_used               DOUBLE    NOT NULL  COMMENT 'PD applied: pd_12m for Stage 1, pd_lifetime for Stage 2/3',
  lgd_used              DOUBLE    NOT NULL  COMMENT 'Blended LGD applied',
  ead_used              DOUBLE    NOT NULL  COMMENT 'EAD applied (AED)',
  discount_factor       DOUBLE    DEFAULT 1 COMMENT 'PV discount factor (EIR-based)',
  macro_scenario        STRING    NOT NULL,
  macro_weight          DOUBLE    NOT NULL,

  -- ECL components (AED)
  ecl_gross             DOUBLE    NOT NULL  COMMENT 'ECL before macro weighting: PD * LGD * EAD * DF',
  ecl_scenario_weighted DOUBLE    NOT NULL  COMMENT 'ECL after applying macro_weight',
  ecl_prior_period      DOUBLE    DEFAULT 0 COMMENT 'ECL from prior reporting period (for P&L movement)',
  ecl_movement          DOUBLE              COMMENT 'ecl_scenario_weighted - ecl_prior_period (P&L charge)',

  -- Lifetime ECL components (for Stage 2/3)
  ecl_year1             DOUBLE              COMMENT 'ECL for year 1 of lifetime horizon',
  ecl_year2             DOUBLE              COMMENT 'ECL for year 2 of lifetime horizon',
  ecl_year3_plus        DOUBLE              COMMENT 'ECL for year 3+ of lifetime horizon (discounted)',

  -- Coverage metrics
  coverage_ratio        DOUBLE              COMMENT 'ecl_scenario_weighted / ead_used (%)',
  provision_floor       DOUBLE    DEFAULT 0 COMMENT 'Regulatory minimum provision if applicable',
  final_provision       DOUBLE    NOT NULL  COMMENT 'MAX(ecl_scenario_weighted, provision_floor)',

  -- Calculation metadata
  calculation_model     STRING              COMMENT 'ECL model identifier',
  calculation_ts        TIMESTAMP DEFAULT current_timestamp(),
  approved_by           STRING              COMMENT 'Risk controller who approved this provision',
  approved_ts           TIMESTAMP,
  is_current            BOOLEAN   DEFAULT TRUE

)
USING DELTA
PARTITIONED BY (reporting_date, ifrs9_stage)
LOCATION 's3://mal-data/ifrs9/delta/provision_calculation/'
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'quality'   = 'ifrs9',
  'owner'     = 'risk-analytics'
);


-- -----------------------------------------------------------------------------
-- 5. PROVISION AUDIT LOG
--    Immutable record of every provision change — required for IFRS 9 disclosures.
--    Captures opening balance, movements, and closing balance per period.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ifrs9.provision_audit (

  audit_id              STRING    NOT NULL,
  facility_id           STRING    NOT NULL,
  customer_key          STRING    NOT NULL,
  reporting_date        DATE      NOT NULL,

  -- Roll-forward components (IFRS 7 disclosure requirements)
  opening_provision     DOUBLE    NOT NULL  COMMENT 'Provision at start of period',
  new_originations      DOUBLE    DEFAULT 0 COMMENT 'ECL on newly originated facilities',
  stage_transfers_in    DOUBLE    DEFAULT 0 COMMENT 'ECL increase from stage downgrades',
  stage_transfers_out   DOUBLE    DEFAULT 0 COMMENT 'ECL release from stage upgrades',
  parameter_changes     DOUBLE    DEFAULT 0 COMMENT 'ECL change due to PD/LGD/EAD model updates',
  macro_overlay_change  DOUBLE    DEFAULT 0 COMMENT 'ECL change due to macro scenario updates',
  write_offs            DOUBLE    DEFAULT 0 COMMENT 'Amounts written off during the period',
  recoveries            DOUBLE    DEFAULT 0 COMMENT 'Cash recovered on previously written-off amounts',
  unwind_of_discount    DOUBLE    DEFAULT 0 COMMENT 'Interest unwind on discounted ECL',
  fx_movement           DOUBLE    DEFAULT 0 COMMENT 'FX translation impact (AED functional currency)',
  closing_provision     DOUBLE    NOT NULL  COMMENT 'Provision at end of period',

  -- Calculated check
  provision_check       DOUBLE              COMMENT 'opening + all movements — should equal closing_provision',
  reconciliation_diff   DOUBLE              COMMENT 'closing_provision - provision_check (should be ~0)',

  -- Metadata
  stage_at_open         INT,
  stage_at_close        INT,
  audit_hash            STRING    NOT NULL  COMMENT 'SHA-256 tamper-evident hash of all provision fields',
  created_ts            TIMESTAMP DEFAULT current_timestamp()

)
USING DELTA
PARTITIONED BY (reporting_date)
LOCATION 's3://mal-data/ifrs9/delta/provision_audit/'
TBLPROPERTIES (
  'delta.appendOnly' = 'true',
  'quality'          = 'ifrs9',
  'compliance'       = 'IFRS7_IFRS9'
);
