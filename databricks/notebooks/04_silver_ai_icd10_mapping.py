# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver encounters — **AI ICD-10 mapping** of free-text diagnoses
# MAGIC - Knowledge base = historical (diagnosis_text → icd10_code) pairs ALREADY in the EDW + official descriptions
# MAGIC - kNN similarity → LLM re-rank for low confidence → human review queue
# MAGIC - Production swap: Databricks **Vector Search** index on `ai_icd_knowledge_base` with an embedding endpoint

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from pyspark.sql import functions as F
from healthstream.env import get_spark, read_table, write_table
from healthstream.ai.icd_mapper import ICDMapper

spark = get_spark()
enc = read_table("bronze", "encounters")
claims = read_table("silver", "claims").select("encounter_id", "icd10_code").dropDuplicates(["encounter_id"])
ref = read_table("bronze", "ref_icd10").select("icd10_code", "icd10_description").toPandas()

# COMMAND ----------
# Historical labelled pairs: encounters before the cut-off already have a billed claim code (coded by HIM).
# New encounters (>= cut-off) arrive uncoded -> AI must code them. Temporal split = realistic (new phrasing appears).
CUTOFF = "2026-09-01"
labelled = enc.join(claims, "encounter_id").cache()
hist, new = labelled.filter(F.col("service_date") < CUTOFF), labelled.filter(F.col("service_date") >= CUTOFF)
mapper = ICDMapper().fit(hist.select("diagnosis_text", "icd10_code").toPandas(), ref)

if "true_icd10" not in new.columns:        # evaluation-only column; absent in real source systems
    new = new.withColumn("true_icd10", F.lit(None).cast("string"))
new_pdf = new.select("encounter_id", "diagnosis_text", "true_icd10").toPandas()
preds = mapper.predict(new_pdf.diagnosis_text)
new_pdf["diagnosis_text_norm"] = new_pdf.diagnosis_text.str.lower()
res = new_pdf.merge(preds, on="diagnosis_text_norm", how="left")

acc = (res.predicted_icd10 == res.true_icd10).mean()
print(f"ICD-10 mapping accuracy on uncoded encounters: {acc:.1%}  (n={len(res):,})")
print(res.mapping_status.value_counts().to_string())
print(res.groupby("mapping_status").apply(lambda g: (g.predicted_icd10 == g.true_icd10).mean(), include_groups=False)
      .rename("accuracy").to_string())
print(res[res.mapping_status == "NEEDS_REVIEW"][["diagnosis_text", "predicted_icd10", "mapping_confidence"]].head(8).to_string(index=False))

# COMMAND ----------
mapping = spark.createDataFrame(res[["encounter_id", "predicted_icd10", "mapping_confidence", "mapping_method", "mapping_status"]])
silver_enc = (enc.join(mapping, "encounter_id", "left")
    .join(claims.withColumnRenamed("icd10_code", "claim_icd10"), "encounter_id", "left")
    .withColumn("icd10_code", F.coalesce("predicted_icd10", "claim_icd10"))   # uncoded rows get the AI code
    .withColumn("icd10_source", F.when(F.col("predicted_icd10").isNotNull(), "AI").otherwise("SOURCE"))
    .withColumn("service_date", F.to_date("service_date"))
    .withColumn("discharge_date", F.to_date("discharge_date"))
    .drop("claim_icd10", "true_icd10", "predicted_icd10"))
write_table(silver_enc, "silver", "encounters")
write_table(mapping.filter("mapping_status = 'NEEDS_REVIEW'"), "audit", "ai_icd_review_queue")
write_table(spark.createDataFrame(mapper.kb), "audit", "ai_icd_knowledge_base")
