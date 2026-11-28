# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver claims — typing, dedupe, **rules + ML anomaly detection + LLM DQ summary**
# MAGIC - Good rows → `silver.claims` (with `dq_flags`, `anomaly_score`, `is_anomaly` — additive columns)
# MAGIC - Blocking failures → `quarantine.claims`
# MAGIC - Every issue → `audit.dq_issue_log` (one row per claim per rule) — feeds a DQ dashboard
# MAGIC - In production also consider **Databricks Lakehouse Monitoring** / DLT expectations for the rule layer.

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from pyspark.sql import functions as F, Window
from healthstream.env import get_spark, read_table, write_table
from healthstream.ai.data_quality import RULES, BLOCKING, anomaly_scores_per_group, summarize_dq

spark = get_spark()
raw = read_table("bronze", "claims")

# COMMAND ----------
# 1) Type casting + dedupe (latest load wins)
typed = (raw
    .withColumn("billed_amt", F.col("billed_amt").cast("decimal(12,2)"))
    .withColumn("allowed_amt", F.col("allowed_amt").cast("decimal(12,2)"))
    .withColumn("submitted_date", F.to_date("submitted_date"))
    .withColumn("telehealth_flag", F.col("telehealth_flag") if "telehealth_flag" in raw.columns else F.lit(None).cast("string")))
w = Window.partitionBy("claim_id").orderBy(F.col("_ingest_ts").desc())
dedup = typed.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
print(f"bronze rows={raw.count():,}  after dedupe={dedup.count():,}")

# COMMAND ----------
# 2) Rule layer -> array of failed rule names per row
flag_exprs = [F.when(F.expr(cond), F.lit(name)) for name, cond in RULES.items()]
checked = dedup.withColumn("dq_flags", F.array_compact(F.array(*flag_exprs)))
blocking = F.arrays_overlap("dq_flags", F.array(*[F.lit(b) for b in BLOCKING]))

issue_log = (checked.select("claim_id", "_load_date", F.explode("dq_flags").alias("rule"))
             .withColumn("severity", F.when(F.col("rule").isin(*BLOCKING), "BLOCKING").otherwise("WARN"))
             .withColumn("detected_ts", F.current_timestamp()))

# COMMAND ----------
# 3) ML layer: IsolationForest per CPT code, distributed with applyInPandas
clean = checked.filter(~blocking)
scores = (clean.select("claim_id", "cpt_code", F.col("billed_amt").cast("double").alias("billed_amt"))
          .groupBy("cpt_code")
          .applyInPandas(anomaly_scores_per_group, schema="claim_id string, anomaly_score double, is_anomaly boolean"))
silver = clean.join(scores, "claim_id", "left")

anom_log = (silver.filter("is_anomaly").select("claim_id", "_load_date")
            .withColumn("rule", F.lit("ML_BILLING_ANOMALY")).withColumn("severity", F.lit("REVIEW"))
            .withColumn("detected_ts", F.current_timestamp()))

# COMMAND ----------
write_table(silver, "silver", "claims")
write_table(checked.filter(blocking), "quarantine", "claims")
write_table(issue_log.unionByName(anom_log), "audit", "dq_issue_log")

# COMMAND ----------
# 4) LLM narrative for the data steward (template fallback if no LLM configured)
counts = {r["rule"]: r["count"] for r in issue_log.groupBy("rule").count().collect()}
n_anom = silver.filter("is_anomaly").count()
samples = [r.asDict() for r in silver.filter("is_anomaly")
           .select("cpt_code", F.col("billed_amt").cast("double"), "payer", "anomaly_score").limit(10).collect()]
summary = summarize_dq(counts, dedup.count(), n_anom, samples)
print(summary)
write_table(spark.createDataFrame([(summary,)], "summary string").withColumn("run_ts", F.current_timestamp()),
            "audit", "dq_daily_summary", mode="append")
