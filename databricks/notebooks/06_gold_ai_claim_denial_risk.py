# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Gold AI — **claim denial-risk model** plugged into the existing fact table
# MAGIC - Label: historical `claim_status` (DENIED vs PAID) already in `fact_claim` → no new labelling needed
# MAGIC - Output: side table `gold.ai_claim_denial_risk` + view `vw_fact_claim_ai` (existing fact untouched)
# MAGIC - Business use: revenue-cycle team works high-risk PENDING claims *before* submission
# MAGIC - Production: MLflow tracking + Unity Catalog model registry, batch scoring as a Databricks Job

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

import numpy as np
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OrdinalEncoder
from healthstream.env import get_spark, read_table, write_table

spark = get_spark()
fc = read_table("gold", "fact_claim")
prov = read_table("gold", "dim_provider").select("provider_sk", "specialty")
pdf = (fc.join(prov, "provider_sk", "left")
       .select("claim_id", "payer", "cpt_code", "encounter_type", "specialty", "icd10_code",
               F.col("billed_amt").cast("double").alias("billed_amt"), "anomaly_score", "claim_status")
       .toPandas())

CAT = ["payer", "cpt_code", "encounter_type", "specialty", "icd10_code"]
NUM = ["billed_amt", "anomaly_score"]
pdf[CAT] = pdf[CAT].fillna("UNK")
train = pdf[pdf.claim_status.isin(["PAID", "DENIED"])]
X, y = train[CAT + NUM], (train.claim_status == "DENIED").astype(int)
Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=0.25, random_state=42, stratify=y)

model = Pipeline([
    ("prep", ColumnTransformer([("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1), CAT)],
                               remainder="passthrough")),
    ("gbm", HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, categorical_features=list(range(len(CAT))),
                                           random_state=42)),
]).fit(Xtr, ytr)
auc = roc_auc_score(yte, model.predict_proba(Xte)[:, 1])
print(f"Denial-risk model AUC = {auc:.3f}  (train={len(Xtr):,}, test={len(Xte):,}, denial rate={y.mean():.1%})")

# COMMAND ----------
try:  # MLflow is pre-installed on Databricks; models register in Unity Catalog
    import mlflow
    from mlflow.models import infer_signature
    from healthstream.env import CATALOG, IS_DATABRICKS
    if IS_DATABRICKS:
        mlflow.set_registry_uri("databricks-uc")
    with mlflow.start_run(run_name="claim_denial_risk"):
        mlflow.log_metric("auc", auc)
        mlflow.sklearn.log_model(model, "model", signature=infer_signature(Xte, model.predict_proba(Xte)[:, 1]),
                                 serialization_format="cloudpickle",  # MLflow 3 defaults to skops, which rejects HistGBM trees
                                 registered_model_name=f"{CATALOG}.gold.claim_denial_risk" if IS_DATABRICKS else None)
except Exception as e:
    print(f"[mlflow] skipped: {e}")

# COMMAND ----------
pdf["denial_risk_score"] = model.predict_proba(pdf[CAT + NUM])[:, 1].round(4)
pdf["risk_band"] = np.select([pdf.denial_risk_score >= 0.5, pdf.denial_risk_score >= 0.25], ["HIGH", "MEDIUM"], "LOW")
pdf["model_version"] = "v1"
risk = spark.createDataFrame(pdf[["claim_id", "denial_risk_score", "risk_band", "model_version"]]) \
            .withColumn("scored_ts", F.current_timestamp())
write_table(risk, "gold", "ai_claim_denial_risk")
risk.groupBy("risk_band").count().orderBy("risk_band").show()
