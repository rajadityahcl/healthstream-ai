# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · One-time setup (Databricks Free Edition or Azure Databricks)
# MAGIC Creates the medallion schemas + a Volume for landing files in the `workspace` catalog
# MAGIC (Free Edition default). On Azure Databricks set env var/cluster conf `HS_CATALOG=healthstream`.
# MAGIC
# MAGIC Optional: tick **generate_sample_data = yes** to create the synthetic EHR directly in the Volume
# MAGIC (no upload needed). Otherwise upload ADF output / CSV batches into the Volume yourself.

# COMMAND ----------
import os, sys, subprocess
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from healthstream.env import get_spark, get_param, CATALOG, VOLUME_ROOT

spark = get_spark()
for schema in ["landing", "bronze", "silver", "gold", "audit", "quarantine"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.files")
print(f"Schemas ready in catalog '{CATALOG}'. Landing volume: {VOLUME_ROOT}")

# COMMAND ----------
if get_param("generate_sample_data", "yes").lower() == "yes":
    subprocess.run([sys.executable, os.path.join(_p, "data_generator", "generate_synthetic_ehr.py"),
                    "--out", VOLUME_ROOT, "--patients", get_param("patients", "2000")], check=True)
    print(os.listdir(VOLUME_ROOT))
