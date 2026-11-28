# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold — rebuild the **EXISTING** EDW star schema (lift & shift of the on-prem model)
# MAGIC Key principle: **same table names, same columns, same grain** as on-prem `edw.*` so Power BI / finance
# MAGIC reports keep working after migration. AI outputs are **additive only**:
# MAGIC - new NULLABLE columns at the end (`anomaly_score`, `dq_flags`, `icd10_source`, `mapping_confidence`)
# MAGIC - new side tables (`ai_*`) + views that join them — never change existing column semantics.

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from pyspark.sql import functions as F
from healthstream.env import get_spark, read_table, write_table, IS_DATABRICKS, table_exists, CATALOG

spark = get_spark()
p = read_table("silver", "patients")
prov = read_table("bronze", "providers")
enc = read_table("silver", "encounters")
clm = read_table("silver", "claims")
ref = read_table("bronze", "ref_icd10")

# COMMAND ----------
# dim_patient — SCD Type 2. Production = Delta MERGE (below). Local = initial load.
SCD2_MERGE = f"""
MERGE INTO {CATALOG}.gold.dim_patient t
USING (
  SELECT s.patient_id AS merge_key, s.* FROM {CATALOG}.silver.patients s
  UNION ALL
  -- changed rows a 2nd time with NULL key -> forces INSERT of the new version
  SELECT NULL AS merge_key, s.* FROM {CATALOG}.silver.patients s
  JOIN {CATALOG}.gold.dim_patient t ON s.patient_id = t.patient_id AND t.is_current
  WHERE s.payer <> t.payer OR s.state <> t.state
) src
ON t.patient_id = src.merge_key AND t.is_current
WHEN MATCHED AND (src.payer <> t.payer OR src.state <> t.state) THEN
  UPDATE SET t.is_current = false, t.effective_to = current_timestamp()
WHEN NOT MATCHED THEN INSERT (patient_sk, patient_id, gender, birth_year, state, payer, effective_from, effective_to, is_current)
  VALUES (xxhash64(src.patient_id, current_timestamp()), src.patient_id, src.gender, src.birth_year, src.state, src.payer,
          current_timestamp(), NULL, true)
"""
if IS_DATABRICKS and table_exists("gold", "dim_patient"):
    spark.sql(SCD2_MERGE)  # 2nd+ run: incremental SCD2 (try it: change a payer in silver.patients and re-run)
else:
    dim_patient = (p.select("patient_id", "gender", "birth_year", "state", "payer")
        .withColumn("patient_sk", F.xxhash64("patient_id"))
        .withColumn("effective_from", F.lit("1900-01-01").cast("timestamp"))
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True)))
    write_table(dim_patient, "gold", "dim_patient")
dim_patient = read_table("gold", "dim_patient").filter("is_current")

# COMMAND ----------
dim_provider = prov.withColumn("provider_sk", F.xxhash64("provider_id")).select("provider_sk", "provider_id", "npi", "specialty", "facility")
dim_diagnosis = ref.select("icd10_code", "icd10_description")
dim_date = (spark.sql("SELECT explode(sequence(to_date('2024-01-01'), to_date('2027-12-31'))) AS full_date")
    .select(F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"), "full_date",
            F.year("full_date").alias("year"), F.month("full_date").alias("month"), F.quarter("full_date").alias("quarter")))
for name, df in [("dim_provider", dim_provider), ("dim_diagnosis", dim_diagnosis), ("dim_date", dim_date)]:
    write_table(df, "gold", name)

# COMMAND ----------
pk = dim_patient.select("patient_id", "patient_sk")
vk = dim_provider.select("provider_id", "provider_sk")

fact_encounter = (enc.join(pk, "patient_id").join(vk, "provider_id")
    .select("encounter_id", "patient_sk", "provider_sk", "icd10_code",
            F.date_format("service_date", "yyyyMMdd").cast("int").alias("date_key"), "encounter_type",
            F.datediff("discharge_date", "service_date").alias("length_of_stay"),
            # ---- additive AI columns ----
            "icd10_source", "mapping_confidence", "mapping_status"))
write_table(fact_encounter, "gold", "fact_encounter")

enc_prov = enc.select("encounter_id", "provider_id", "encounter_type")
fact_claim = (clm.join(pk, "patient_id").join(enc_prov, "encounter_id", "left").join(vk, "provider_id", "left")
    .select("claim_id", "encounter_id", "patient_sk", "provider_sk", "icd10_code",
            F.date_format("submitted_date", "yyyyMMdd").cast("int").alias("date_key"), "cpt_code",
            "billed_amt", "allowed_amt", "claim_status",
            # ---- additive AI columns ----
            "payer", "encounter_type", "telehealth_flag",
            F.concat_ws(",", "dq_flags").alias("dq_flags"), "anomaly_score", "is_anomaly"))
write_table(fact_claim, "gold", "fact_claim")

for t in ["dim_patient", "dim_provider", "dim_diagnosis", "dim_date", "fact_encounter", "fact_claim"]:
    print(f"gold.{t:15s} {read_table('gold', t).count():>8,} rows")
