/* =====================================================================
   ON-PREM SOURCE: SQL Server hospital EDW  (the model that ALREADY EXISTS)
   This is what you are migrating. You do NOT redesign it — you lift it,
   then add AI around it without breaking downstream reports.
   ===================================================================== */
CREATE DATABASE HospitalEDW;
GO
USE HospitalEDW;
GO
CREATE SCHEMA edw;
GO
CREATE SCHEMA etl;
GO

-- ---------- OLTP-ish source tables (fed by Epic/Cerner extracts) ----------
CREATE TABLE dbo.patients (
    patient_id     VARCHAR(20) PRIMARY KEY,
    mrn            VARCHAR(20) NOT NULL,
    first_name     VARCHAR(50), last_name VARCHAR(50),
    dob            DATE, gender CHAR(1), zip VARCHAR(10), state CHAR(2),
    payer          VARCHAR(50), member_id VARCHAR(20), phone VARCHAR(20),
    last_updated   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE dbo.providers (
    provider_id VARCHAR(20) PRIMARY KEY, npi VARCHAR(10), provider_name VARCHAR(100),
    specialty VARCHAR(50), facility VARCHAR(100)
);
CREATE TABLE dbo.encounters (
    encounter_id VARCHAR(20) PRIMARY KEY, patient_id VARCHAR(20), provider_id VARCHAR(20),
    encounter_type VARCHAR(20), service_date DATE, discharge_date DATE,
    diagnosis_text VARCHAR(255),                      -- free text typed by clinicians (messy)
    last_updated DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE dbo.claims (
    claim_id VARCHAR(20) PRIMARY KEY, encounter_id VARCHAR(20), patient_id VARCHAR(20),
    member_id VARCHAR(20), payer VARCHAR(50), cpt_code VARCHAR(10), icd10_code VARCHAR(10),
    billed_amt DECIMAL(12,2), allowed_amt DECIMAL(12,2), claim_status VARCHAR(10),
    submitted_date DATE, last_updated DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE dbo.clinical_notes (
    note_id VARCHAR(20) PRIMARY KEY, encounter_id VARCHAR(20), patient_id VARCHAR(20),
    author_provider_id VARCHAR(20), note_text NVARCHAR(MAX), note_date DATE,
    last_updated DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

-- ---------- Existing star schema consumed by Power BI / finance today ----------
CREATE TABLE edw.dim_patient (            -- SCD Type 2
    patient_sk BIGINT IDENTITY PRIMARY KEY, patient_id VARCHAR(20), gender CHAR(1),
    birth_year INT, state CHAR(2), payer VARCHAR(50),
    effective_from DATETIME2, effective_to DATETIME2, is_current BIT
);
CREATE TABLE edw.dim_provider (provider_sk BIGINT IDENTITY PRIMARY KEY, provider_id VARCHAR(20),
    npi VARCHAR(10), specialty VARCHAR(50), facility VARCHAR(100));
CREATE TABLE edw.dim_diagnosis (icd10_code VARCHAR(10) PRIMARY KEY, icd10_description VARCHAR(255));
CREATE TABLE edw.dim_date (date_key INT PRIMARY KEY, full_date DATE, [year] INT, [month] INT, [quarter] INT);
CREATE TABLE edw.fact_encounter (encounter_id VARCHAR(20) PRIMARY KEY, patient_sk BIGINT, provider_sk BIGINT,
    icd10_code VARCHAR(10), date_key INT, encounter_type VARCHAR(20), length_of_stay INT);
CREATE TABLE edw.fact_claim (claim_id VARCHAR(20) PRIMARY KEY, encounter_id VARCHAR(20), patient_sk BIGINT,
    provider_sk BIGINT, icd10_code VARCHAR(10), date_key INT, cpt_code VARCHAR(10),
    billed_amt DECIMAL(12,2), allowed_amt DECIMAL(12,2), claim_status VARCHAR(10));

-- ---------- Migration control: watermark table for incremental (delta) loads ----------
CREATE TABLE etl.watermark (
    table_name VARCHAR(100) PRIMARY KEY,
    watermark_column VARCHAR(100),
    last_watermark DATETIME2 NOT NULL DEFAULT '1900-01-01'
);
INSERT INTO etl.watermark VALUES
 ('dbo.patients','last_updated','1900-01-01'), ('dbo.encounters','last_updated','1900-01-01'),
 ('dbo.claims','last_updated','1900-01-01'),   ('dbo.clinical_notes','last_updated','1900-01-01');

-- Stored proc ADF calls after each successful copy
CREATE OR ALTER PROCEDURE etl.usp_update_watermark @table_name VARCHAR(100), @new_wm DATETIME2 AS
BEGIN
  UPDATE etl.watermark SET last_watermark = @new_wm WHERE table_name = @table_name;
END;
GO

-- Optional alternative to watermarks: native Change Data Capture
-- EXEC sys.sp_cdc_enable_db;
-- EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='claims', @role_name=NULL;
