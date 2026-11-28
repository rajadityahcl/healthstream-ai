-- =====================================================================
-- 03 · Introducing AI INTO the existing model with Snowflake Cortex
--      (LLMs run inside Snowflake -> de-identified data never leaves the account)
--      Function names: SNOWFLAKE.CORTEX.* (newer AISQL equivalents: AI_COMPLETE, AI_CLASSIFY, AI_EMBED, AI_AGG)
-- =====================================================================
USE SCHEMA HEALTHSTREAM.AI;
USE WAREHOUSE WH_AI;

-- (a) Join the Databricks ML score onto the existing fact WITHOUT altering it
CREATE OR REPLACE VIEW HEALTHSTREAM.GOLD.VW_FACT_CLAIM_AI AS
SELECT f.*, r.DENIAL_RISK_SCORE, r.RISK_BAND, r.MODEL_VERSION
FROM HEALTHSTREAM.GOLD.FACT_CLAIM f
LEFT JOIN HEALTHSTREAM.AI.CLAIM_DENIAL_RISK r USING (CLAIM_ID);

-- (b) Clinical note summarisation + structured extraction (de-identified notes only)
CREATE OR REPLACE TABLE NOTE_INSIGHTS AS
SELECT NOTE_ID, ENCOUNTER_ID,
       SNOWFLAKE.CORTEX.SUMMARIZE(NOTE_DEID)                                               AS NOTE_SUMMARY,
       SNOWFLAKE.CORTEX.CLASSIFY_TEXT(NOTE_DEID, ['follow-up needed', 'no follow-up', 'urgent referral']):label::STRING AS FOLLOWUP_CLASS,
       SNOWFLAKE.CORTEX.EXTRACT_ANSWER(NOTE_DEID, 'What is the treatment plan?')[0]:answer::STRING           AS PLAN_EXTRACT
FROM HEALTHSTREAM.AI.CLINICAL_NOTES_DEID
LIMIT 500;   -- trial-friendly: Cortex is billed per token; remove LIMIT for full runs

-- (c) ICD-10 mapping inside Snowflake: vector embeddings + cosine similarity (same idea as notebook 04)
CREATE OR REPLACE TABLE ICD_KB_EMBEDDINGS AS
SELECT ICD10_CODE, ICD10_DESCRIPTION,
       SNOWFLAKE.CORTEX.EMBED_TEXT_768('snowflake-arctic-embed-m-v1.5', ICD10_DESCRIPTION) AS EMB
FROM HEALTHSTREAM.GOLD.DIM_DIAGNOSIS;

CREATE OR REPLACE TABLE ICD_REVIEW_SUGGESTIONS AS
WITH q AS (
  SELECT r.ENCOUNTER_ID, e.DIAGNOSIS_TEXT,
         SNOWFLAKE.CORTEX.EMBED_TEXT_768('snowflake-arctic-embed-m-v1.5', e.DIAGNOSIS_TEXT) AS EMB
  FROM HEALTHSTREAM.AUDIT.AI_ICD_REVIEW_QUEUE r
  JOIN HEALTHSTREAM.RAW.ENCOUNTERS e USING (ENCOUNTER_ID))
SELECT q.ENCOUNTER_ID, q.DIAGNOSIS_TEXT, k.ICD10_CODE, k.ICD10_DESCRIPTION,
       VECTOR_COSINE_SIMILARITY(q.EMB, k.EMB) AS SIM
FROM q CROSS JOIN ICD_KB_EMBEDDINGS k
QUALIFY ROW_NUMBER() OVER (PARTITION BY q.ENCOUNTER_ID ORDER BY SIM DESC) <= 3;

-- (d) LLM explanation for high-risk claims -> revenue-cycle worklist
CREATE OR REPLACE VIEW VW_HIGH_RISK_CLAIM_WORKLIST AS
SELECT c.CLAIM_ID, c.PAYER, c.CPT_CODE, c.ICD10_CODE, c.BILLED_AMT, c.DENIAL_RISK_SCORE,
       SNOWFLAKE.CORTEX.COMPLETE('llama3.1-70b',
         'In 2 short bullet points, give the likely denial reasons and a pre-submission fix for this claim. ' ||
         'Payer: ' || c.PAYER || ', CPT: ' || c.CPT_CODE || ', ICD-10: ' || c.ICD10_CODE ||
         ', billed: ' || c.BILLED_AMT || ', DQ flags: ' || COALESCE(c.DQ_FLAGS, 'none') ||
         ', anomaly score: ' || ROUND(c.ANOMALY_SCORE, 2)) AS AI_RECOMMENDATION
FROM HEALTHSTREAM.GOLD.VW_FACT_CLAIM_AI c
WHERE c.CLAIM_STATUS = 'PENDING' AND c.RISK_BAND = 'HIGH';

-- (e) PHI governance demo: tag a column AFTER the load (loading with overwrite recreates tables)
ALTER TABLE HEALTHSTREAM.GOLD.DIM_PATIENT MODIFY COLUMN PATIENT_ID SET TAG HEALTHSTREAM.AUDIT.PHI = 'DIRECT_IDENTIFIER';
-- Test:  USE ROLE ROLE_ANALYST;  SELECT PATIENT_ID FROM HEALTHSTREAM.GOLD.DIM_PATIENT LIMIT 5;   -> ***MASKED***

-- (f) Natural-language analytics: Cortex Analyst uses snowflake/semantic_model.yaml (upload to a stage)
-- CREATE STAGE HEALTHSTREAM.AI.SEMANTIC_MODELS;  PUT file://semantic_model.yaml @HEALTHSTREAM.AI.SEMANTIC_MODELS;
