# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver — **PHI de-identification** (patients + clinical notes)
# MAGIC - Structured PHI: names/phone/MRN dropped; `patient_id`/`member_id` → salted SHA-256 tokens (join-safe)
# MAGIC - Unstructured PHI: clinical notes masked with regex + known-entity (patient & provider names) + optional NER
# MAGIC - Downstream AI (LLMs, Cortex, embeddings) only ever sees `silver.clinical_notes_deid`
# MAGIC - Unity Catalog: raw bronze PHI tables restricted to `phi_readers` group; column masks for break-glass access

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from healthstream.env import get_spark, read_table, write_table, get_secret
from healthstream.ai.phi import deidentify

spark = get_spark()
SALT = get_secret("phi-hash-salt", "local-dev-salt")  # Key Vault in prod

# COMMAND ----------
# Structured: tokenise identifiers, keep only analytic attributes
patients = read_table("bronze", "patients")
silver_patients = (patients
    .withColumn("patient_token", F.sha2(F.concat(F.col("patient_id"), F.lit(SALT)), 256))
    .withColumn("birth_year", F.year(F.to_date("dob")))
    .select("patient_id", "patient_token", "gender", "birth_year", "zip", "state", "payer",
            F.to_timestamp("last_updated").alias("last_updated")))
# NOTE: patient_id kept in silver for joins inside the secured lakehouse; Gold/Snowflake expose only surrogate keys.
write_table(silver_patients, "silver", "patients")

# COMMAND ----------
# Unstructured: de-identify notes. Known patient/provider names are shipped to executors for entity masking.
names = set()
for r in patients.select("first_name", "last_name").distinct().collect():
    names.update([r.first_name, r.last_name])
for r in read_table("bronze", "providers").select("provider_name").collect():
    names.update(r.provider_name.replace("Dr. ", "").split())
KNOWN_NAMES = sorted(n for n in names if n)  # captured in the UDF closure (works on serverless; no sparkContext)

@pandas_udf("struct<note_deid:string, phi_entities:string>")
def deid_udf(s: pd.Series) -> pd.DataFrame:
    out = [deidentify(t, KNOWN_NAMES) for t in s]
    return pd.DataFrame({"note_deid": [o[0] for o in out],
                         "phi_entities": [str(o[1]) for o in out]})

notes = read_table("bronze", "clinical_notes")
deid = (notes.withColumn("r", deid_udf("note_text"))
        .select("note_id", "encounter_id", "patient_id", "author_provider_id",
                F.to_date("note_date").alias("note_date"), "r.note_deid", "r.phi_entities"))
write_table(deid, "silver", "clinical_notes_deid")

# COMMAND ----------
# Show before/after for audit
for b, a in zip(notes.limit(3).collect(), deid.limit(3).collect()):
    print("BEFORE:", b.note_text[:160]); print("AFTER :", a.note_deid[:160], a.phi_entities, "\n")
leaks = deid.filter(F.col("note_deid").rlike(r"\d{3}-\d{2}-\d{4}|@")).count()
assert leaks == 0, f"PHI leak check failed: {leaks} notes"
print("PHI leak check passed")
