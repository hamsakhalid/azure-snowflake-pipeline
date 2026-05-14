-- ============================================================
-- MEDICORE_DB — Full Star Schema DDL
-- Snowflake | Healthcare Claims Data Warehouse
-- ============================================================

-- ── 1. DATABASE & SCHEMAS ────────────────────────────────────

CREATE DATABASE IF NOT EXISTS MEDICORE_DB;
USE DATABASE MEDICORE_DB;

CREATE SCHEMA IF NOT EXISTS STAGING  COMMENT = 'Transient landing zone — cleared after each pipeline run';
CREATE SCHEMA IF NOT EXISTS DIM      COMMENT = 'Dimension tables with SCD Type 2 history';
CREATE SCHEMA IF NOT EXISTS FACT     COMMENT = 'Append-only fact tables';
CREATE SCHEMA IF NOT EXISTS REPORTING COMMENT = 'Pre-aggregated views for Power BI';

-- ── 2. VIRTUAL WAREHOUSE ─────────────────────────────────────

CREATE WAREHOUSE IF NOT EXISTS MEDICORE_WH
  WAREHOUSE_SIZE = 'SMALL'
  AUTO_SUSPEND   = 120
  AUTO_RESUME    = TRUE
  COMMENT        = 'Data pipeline warehouse — auto-suspends after 2 min idle';


-- ============================================================
-- STAGING TABLES (transient — no Fail-Safe cost)
-- ============================================================

CREATE OR REPLACE TRANSIENT TABLE STAGING.STG_CLAIMS (
    CLAIM_ID            VARCHAR(50)     NOT NULL,
    PATIENT_ID          VARCHAR(50)     NOT NULL,
    PROVIDER_ID         VARCHAR(20)     NOT NULL,
    SERVICE_DATE        DATE,
    CLAIM_AMOUNT        NUMBER(12, 2),
    DIAGNOSIS_CODE      VARCHAR(10),
    CLAIM_STATUS        VARCHAR(20),
    IS_HIGH_COST_FLAG   BOOLEAN         DEFAULT FALSE,
    CLAIM_AGE_DAYS      NUMBER(5),
    _PIPELINE_RUN_ID    VARCHAR(30),
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    _SOURCE_SYSTEM      VARCHAR(50)
);

CREATE OR REPLACE TRANSIENT TABLE STAGING.STG_PROVIDERS (
    PROVIDER_NPI        VARCHAR(20)     NOT NULL,
    PROVIDER_FIRST_NAME VARCHAR(100),
    PROVIDER_LAST_NAME  VARCHAR(100),
    SPECIALTY           VARCHAR(100),
    PRACTICE_NAME       VARCHAR(200),
    STATE               CHAR(2),
    ZIP_CODE            VARCHAR(10),
    IS_IN_NETWORK       BOOLEAN,
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TRANSIENT TABLE STAGING.STG_PATIENTS (
    PATIENT_ID          VARCHAR(50)     NOT NULL,
    PATIENT_FIRST_NAME  VARCHAR(50),    -- PHI masked before load
    PATIENT_LAST_NAME   VARCHAR(50),    -- PHI masked before load
    PATIENT_DOB         VARCHAR(16),    -- PHI masked (hashed)
    INSURANCE_PLAN_ID   VARCHAR(30),
    MEMBER_SINCE_DATE   DATE,
    STATE               CHAR(2),
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);


-- ============================================================
-- DIMENSION TABLES (SCD Type 2)
-- ============================================================

CREATE TABLE IF NOT EXISTS DIM.DIM_PATIENT (
    PATIENT_SK          NUMBER          AUTOINCREMENT PRIMARY KEY,  -- Surrogate key
    PATIENT_ID          VARCHAR(50)     NOT NULL,                   -- Natural key (masked)
    PATIENT_FIRST_NAME  VARCHAR(50),
    PATIENT_LAST_NAME   VARCHAR(50),
    PATIENT_DOB         VARCHAR(16),
    INSURANCE_PLAN_ID   VARCHAR(30),
    MEMBER_SINCE_DATE   DATE,
    STATE               CHAR(2),
    -- SCD2 columns
    EFF_START_DATE      DATE            NOT NULL DEFAULT CURRENT_DATE(),
    EFF_END_DATE        DATE            NOT NULL DEFAULT '9999-12-31',
    IS_CURRENT          BOOLEAN         NOT NULL DEFAULT TRUE,
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM.DIM_PROVIDER (
    PROVIDER_SK         NUMBER          AUTOINCREMENT PRIMARY KEY,
    PROVIDER_NPI        VARCHAR(20)     NOT NULL,
    PROVIDER_FIRST_NAME VARCHAR(100),
    PROVIDER_LAST_NAME  VARCHAR(100),
    SPECIALTY           VARCHAR(100),
    PRACTICE_NAME       VARCHAR(200),
    STATE               CHAR(2),
    ZIP_CODE            VARCHAR(10),
    IS_IN_NETWORK       BOOLEAN,
    -- SCD2 columns
    EFF_START_DATE      DATE            NOT NULL DEFAULT CURRENT_DATE(),
    EFF_END_DATE        DATE            NOT NULL DEFAULT '9999-12-31',
    IS_CURRENT          BOOLEAN         NOT NULL DEFAULT TRUE,
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS DIM.DIM_DATE (
    DATE_SK             NUMBER          PRIMARY KEY,   -- YYYYMMDD format
    FULL_DATE           DATE            NOT NULL,
    YEAR                SMALLINT,
    QUARTER             TINYINT,
    MONTH               TINYINT,
    MONTH_NAME          VARCHAR(10),
    WEEK_OF_YEAR        TINYINT,
    DAY_OF_WEEK         TINYINT,
    DAY_NAME            VARCHAR(10),
    IS_WEEKEND          BOOLEAN,
    IS_HOLIDAY          BOOLEAN         DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS DIM.DIM_DIAGNOSIS (
    DIAGNOSIS_SK        NUMBER          AUTOINCREMENT PRIMARY KEY,
    ICD10_CODE          VARCHAR(10)     NOT NULL UNIQUE,
    DESCRIPTION         VARCHAR(500),
    CATEGORY            VARCHAR(100),   -- e.g. Cardiovascular, Respiratory
    CHAPTER             VARCHAR(200),
    IS_BILLABLE         BOOLEAN
);


-- ============================================================
-- FACT TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS FACT.FACT_CLAIMS (
    CLAIM_SK            NUMBER          AUTOINCREMENT PRIMARY KEY,
    -- Foreign keys
    PATIENT_SK          NUMBER          REFERENCES DIM.DIM_PATIENT(PATIENT_SK),
    PROVIDER_SK         NUMBER          REFERENCES DIM.DIM_PROVIDER(PROVIDER_SK),
    DIAGNOSIS_SK        NUMBER          REFERENCES DIM.DIM_DIAGNOSIS(DIAGNOSIS_SK),
    SERVICE_DATE_SK     NUMBER          REFERENCES DIM.DIM_DATE(DATE_SK),
    -- Natural key (for MERGE)
    CLAIM_ID            VARCHAR(50)     NOT NULL UNIQUE,
    -- Measures
    CLAIM_AMOUNT        NUMBER(12, 2),
    ALLOWED_AMOUNT      NUMBER(12, 2),
    PAID_AMOUNT         NUMBER(12, 2),
    PATIENT_COPAY       NUMBER(10, 2),
    -- Attributes
    CLAIM_STATUS        VARCHAR(20),
    IS_HIGH_COST_FLAG   BOOLEAN         DEFAULT FALSE,
    CLAIM_AGE_DAYS      NUMBER(5),
    -- Audit
    _PIPELINE_RUN_ID    VARCHAR(30),
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    _LAST_UPDATED       TIMESTAMP_NTZ
);


-- ============================================================
-- REPORTING VIEWS (Power BI layer)
-- ============================================================

CREATE OR REPLACE VIEW REPORTING.VW_CLAIMS_SUMMARY AS
SELECT
    d.FULL_DATE                             AS service_date,
    d.YEAR,
    d.MONTH_NAME,
    dp.SPECIALTY                            AS provider_specialty,
    dp.STATE                                AS provider_state,
    diag.CATEGORY                           AS diagnosis_category,
    fc.CLAIM_STATUS,
    COUNT(fc.CLAIM_SK)                      AS total_claims,
    SUM(fc.CLAIM_AMOUNT)                    AS total_billed,
    SUM(fc.PAID_AMOUNT)                     AS total_paid,
    AVG(fc.CLAIM_AMOUNT)                    AS avg_claim_amount,
    SUM(CASE WHEN fc.IS_HIGH_COST_FLAG THEN 1 ELSE 0 END) AS high_cost_claims
FROM   FACT.FACT_CLAIMS fc
JOIN   DIM.DIM_DATE     d    ON fc.SERVICE_DATE_SK = d.DATE_SK
JOIN   DIM.DIM_PROVIDER dp   ON fc.PROVIDER_SK     = dp.PROVIDER_SK AND dp.IS_CURRENT
LEFT JOIN DIM.DIM_DIAGNOSIS diag ON fc.DIAGNOSIS_SK = diag.DIAGNOSIS_SK
GROUP BY 1,2,3,4,5,6,7;


CREATE OR REPLACE VIEW REPORTING.VW_PROVIDER_PERFORMANCE AS
SELECT
    dp.PROVIDER_NPI,
    dp.PROVIDER_FIRST_NAME || ' ' || dp.PROVIDER_LAST_NAME AS provider_name,
    dp.SPECIALTY,
    dp.IS_IN_NETWORK,
    COUNT(fc.CLAIM_SK)         AS total_claims,
    SUM(fc.CLAIM_AMOUNT)       AS total_billed,
    SUM(fc.PAID_AMOUNT)        AS total_paid,
    AVG(fc.CLAIM_AMOUNT)       AS avg_claim_amount,
    SUM(CASE WHEN fc.CLAIM_STATUS = 'DENIED' THEN 1 ELSE 0 END) AS denied_claims,
    ROUND(
        SUM(CASE WHEN fc.CLAIM_STATUS = 'DENIED' THEN 1.0 ELSE 0 END) / COUNT(*) * 100
    , 2)                       AS denial_rate_pct
FROM   DIM.DIM_PROVIDER  dp
JOIN   FACT.FACT_CLAIMS  fc ON dp.PROVIDER_SK = fc.PROVIDER_SK
WHERE  dp.IS_CURRENT = TRUE
GROUP BY 1,2,3,4;


CREATE OR REPLACE VIEW REPORTING.VW_MONTHLY_COST_TREND AS
SELECT
    d.YEAR,
    d.MONTH,
    d.MONTH_NAME,
    SUM(fc.CLAIM_AMOUNT)       AS total_billed,
    SUM(fc.PAID_AMOUNT)        AS total_paid,
    COUNT(fc.CLAIM_SK)         AS claim_count,
    AVG(fc.CLAIM_AMOUNT)       AS avg_claim_amount,
    -- Month-over-month growth
    LAG(SUM(fc.CLAIM_AMOUNT)) OVER (ORDER BY d.YEAR, d.MONTH) AS prev_month_billed,
    ROUND(
        (SUM(fc.CLAIM_AMOUNT) - LAG(SUM(fc.CLAIM_AMOUNT)) OVER (ORDER BY d.YEAR, d.MONTH))
        / NULLIF(LAG(SUM(fc.CLAIM_AMOUNT)) OVER (ORDER BY d.YEAR, d.MONTH), 0) * 100
    , 2)                       AS mom_growth_pct
FROM   FACT.FACT_CLAIMS fc
JOIN   DIM.DIM_DATE d ON fc.SERVICE_DATE_SK = d.DATE_SK
GROUP BY 1,2,3
ORDER BY 1,2;
