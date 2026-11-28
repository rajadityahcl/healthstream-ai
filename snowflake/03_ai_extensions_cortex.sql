-- =====================================================================
-- 03 · Introducing AI INTO the existing model (Snowflake serving layer)
--      TRIAL-SAFE VERSION: Snowflake trial accounts block the AI/LLM functions
--      (AI_SUMMARIZE, AI_CLASSIFY, AI_EXTRACT, AI_COMPLETE...). Every AI step below
--      runs with deterministic SQL; the paid-account Cortex version is kept at the
--      bottom of this file (section Z) to switch back to.
--      The LLM work itself runs in the pipeline (Ollama locally / Databricks).
-- =====================================================================
USE SCHEMA HEALTHSTREAM.AI;
USE WAREHOUSE WH_AI;

-- (a) Join the Databricks ML score onto the existing fact WITHOUT altering it
CREATE OR REPLACE VIEW HEALTHSTREAM.GOLD.VW_FACT_CLAIM_AI AS
SELECT f.*, r.DENIAL_RISK_SCORE, r.RISK_BAND, r.MODEL_VERSION
FROM HEALTHSTREAM.GOLD.FACT_CLAIM f
LEFT JOIN HEALTHSTREAM.AI.CLAIM_DENIAL_RISK r USING (CLAIM_ID);

-- (b) Clinical note insights from de-identified notes (SQL version)
CREATE OR REPLACE TABLE NOTE_INSIGHTS AS
SELECT NOTE_ID, ENCOUNTER_ID,
       SPLIT_PART(NOTE_DEID, '.', 1) || '.'                          AS NOTE_SUMMARY,    -- paid: AI_SUMMARIZE(NOTE_DEID)
       CASE WHEN NOTE_DEID ILIKE '%urgent%' OR NOTE_DEID ILIKE '%refer%'    THEN 'urgent referral'
            WHEN NOTE_DEID ILIKE '%follow up%' OR NOTE_DEID ILIKE '%f/u%'   THEN 'follow-up needed'
            ELSE 'no follow-up' END                                  AS FOLLOWUP_CLASS,  -- paid: AI_CLASSIFY(...):labels[0]
       REGEXP_SUBSTR(NOTE_DEID, 'Plan: ([^.]*)', 1, 1, 'e')          AS PLAN_EXTRACT     -- paid: AI_EXTRACT(...)
FROM HEALTHSTREAM.AI.CLINICAL_NOTES_DEID;

-- (c) ICD-10 suggestions for the human-review queue:
--     fuzzy match (Jaro-Winkler) against HISTORICALLY CODED diagnosis text -> top-3 codes per encounter.
--     Same "learn from codes already in the EDW" idea as the Python mapper (notebook 04).
CREATE OR REPLACE TABLE ICD_REVIEW_SUGGESTIONS AS
WITH q AS (
  SELECT r.ENCOUNTER_ID, e.DIAGNOSIS_TEXT
  FROM HEALTHSTREAM.AUDIT.AI_ICD_REVIEW_QUEUE r
  JOIN HEALTHSTREAM.RAW.ENCOUNTERS e USING (ENCOUNTER_ID)),
kb AS (
  SELECT DISTINCT LOWER(DIAGNOSIS_TEXT) AS KB_TEXT, ICD10_CODE
  FROM HEALTHSTREAM.RAW.ENCOUNTERS WHERE ICD10_SOURCE = 'SOURCE'),
scored AS (
  SELECT q.ENCOUNTER_ID, q.DIAGNOSIS_TEXT, kb.ICD10_CODE,
         MAX(JAROWINKLER_SIMILARITY(LOWER(q.DIAGNOSIS_TEXT), kb.KB_TEXT)) AS SIM
  FROM q CROSS JOIN kb
  GROUP BY 1, 2, 3)
SELECT s.ENCOUNTER_ID, s.DIAGNOSIS_TEXT, s.ICD10_CODE, d.ICD10_DESCRIPTION, s.SIM
FROM scored s JOIN HEALTHSTREAM.GOLD.DIM_DIAGNOSIS d USING (ICD10_CODE)
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.ENCOUNTER_ID ORDER BY s.SIM DESC) <= 3;

-- (d) Revenue-cycle worklist: high-risk pending claims + rule-based reasons (paid: AI_COMPLETE tips)
CREATE OR REPLACE VIEW VW_HIGH_RISK_CLAIM_WORKLIST AS
SELECT c.CLAIM_ID, c.PAYER, c.CPT_CODE, c.ICD10_CODE, c.BILLED_AMT, c.DENIAL_RISK_SCORE,
       ARRAY_TO_STRING(ARRAY_CONSTRUCT_COMPACT(
         IFF(c.PAYER IN ('Medicaid', 'Cigna'), 'High-denial payer: verify eligibility and prior auth', NULL),
         IFF(c.CPT_CODE IN ('99285', '99223'), 'High-acuity CPT: attach documentation supporting level of service', NULL),
         IFF(c.IS_ANOMALY, 'Billed amount unusual for this CPT: check charge entry / units', NULL),
         IFF(NULLIF(c.DQ_FLAGS, '') IS NOT NULL, 'Data-quality flags: ' || c.DQ_FLAGS, NULL)
       ), ' | ')                                                      AS RECOMMENDATION
FROM HEALTHSTREAM.GOLD.VW_FACT_CLAIM_AI c
WHERE c.CLAIM_STATUS = 'PENDING' AND c.RISK_BAND = 'HIGH';

-- (e) PHI governance demo: tag a column AFTER the load (loading with overwrite recreates tables)
ALTER TABLE HEALTHSTREAM.GOLD.DIM_PATIENT MODIFY COLUMN PATIENT_ID SET TAG HEALTHSTREAM.AUDIT.PHI = 'DIRECT_IDENTIFIER';
-- Test:  USE ROLE ROLE_ANALYST;  SELECT PATIENT_ID FROM HEALTHSTREAM.GOLD.DIM_PATIENT LIMIT 5;   -> ***MASKED***

-- (f) Natural-language analytics: Cortex Analyst uses snowflake/semantic_model.yaml (paid accounts)
-- CREATE STAGE HEALTHSTREAM.AI.SEMANTIC_MODELS;  PUT file://semantic_model.yaml @HEALTHSTREAM.AI.SEMANTIC_MODELS;

/* =====================================================================
   (Z) PAID-ACCOUNT CORTEX VERSION — swap in for (b), (c), (d) when AI functions are enabled
   ---------------------------------------------------------------------
   (b) AI_SUMMARIZE(NOTE_DEID) AS NOTE_SUMMARY,
       AI_CLASSIFY(NOTE_DEID, ['follow-up needed','no follow-up','urgent referral']):labels[0]::STRING AS FOLLOWUP_CLASS,
       AI_EXTRACT(text => NOTE_DEID, responseFormat => {'plan': 'What is the treatment plan?'}) AS PLAN_EXTRACT
   (c) AI_EMBED('snowflake-arctic-embed-m-v1.5', text) on both sides + VECTOR_COSINE_SIMILARITY(q.EMB, k.EMB)
   (d) AI_COMPLETE('llama3.1-70b', 'In 2 short bullet points, give the likely denial reasons and a pre-submission fix. '
         || 'Payer: ' || c.PAYER || ', CPT: ' || c.CPT_CODE || ', ICD-10: ' || c.ICD10_CODE
         || ', DQ flags: ' || COALESCE(c.DQ_FLAGS,'none')) AS AI_RECOMMENDATION
   ===================================================================== */
