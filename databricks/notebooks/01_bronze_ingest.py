# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze ingest (landing → bronze) + **AI schema-drift agent**
# MAGIC Accepts both landing layouts:
# MAGIC - **ADF output** (parquet): `<landing>/hospital_edw/<entity>/load_date=YYYY-MM-DD/*.parquet`
# MAGIC - **Generator output** (CSV): `<landing>/batch_YYYY_MM_DD/<entity>.csv`
# MAGIC
# MAGIC Bronze = source-conformed, all STRING columns, plus audit columns (`_load_date`, `_source_file`, `_ingest_ts`).
# MAGIC AI step: each batch's schema is checked against the data contract. Safe renames are auto-applied, new columns
# MAGIC are allowed through schema evolution, and breaking changes are quarantined.
# MAGIC `ingest_mode=autoloader` switches to Auto Loader (production, incremental, exactly-once).

# COMMAND ----------
import os, sys, json, glob
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from pyspark.sql import functions as F
from healthstream.env import get_spark, write_table, LANDING, path, get_param, table_name
from healthstream.ai.schema_drift import detect_drift

spark = get_spark()
ENTITIES = ["patients", "providers", "encounters", "claims", "clinical_notes", "ref_icd10"]
INGEST_MODE = get_param("ingest_mode", "batch")

# COMMAND ----------
def autoloader_stream(entity: str):
    """Production path. Auto Loader tracks processed files in the checkpoint; availableNow = batch-style run."""
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", path("bronze", f"_schemas/{entity}"))
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{LANDING}/hospital_edw/{entity}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingest_ts", F.current_timestamp())
            .writeStream.option("checkpointLocation", path("bronze", f"_checkpoints/{entity}"))
            .option("mergeSchema", "true").trigger(availableNow=True)
            .toTable(table_name("bronze", entity)))


def landed_batches():
    """Yield (load_date, entity, reader-fn) for every landed batch, oldest first."""
    out = []
    for d in glob.glob(f"{LANDING}/hospital_edw/*/load_date=*"):                     # ADF parquet layout
        entity, load_date = d.split("/")[-2], d.split("load_date=")[-1]
        out.append((load_date, entity, d, "parquet"))
    for b in glob.glob(f"{LANDING}/batch_*"):                                          # generator CSV layout
        load_date = b.split("batch_")[-1].replace("_", "-")
        for e in ENTITIES:
            if os.path.exists(f"{b}/{e}.csv"):
                out.append((load_date, e, f"{b}/{e}.csv", "csv"))
    return sorted(out)

# COMMAND ----------
if INGEST_MODE == "autoloader":
    for e in ENTITIES:
        autoloader_stream(e)
else:
    drift_log, written = [], set()
    for load_date, entity, src, fmt in landed_batches():
        df = (spark.read.parquet(src) if fmt == "parquet"
              else spark.read.option("header", True).option("inferSchema", False).csv(src))
        df = df.select([F.col(c).cast("string").alias(c) for c in df.columns])     # bronze = strings

        # ---- AI schema-drift agent ----
        decision = detect_drift(entity, df.columns)
        drift_log.append({"entity": entity, "load_date": load_date,
                          **{k: v if isinstance(v, str) else json.dumps(v) for k, v in decision.items()}})
        if decision["status"] == "BREAKING":
            print(f"[drift] {entity} {load_date} BREAKING {decision['breaking']} -> quarantined")
            write_table(df, "quarantine", f"{entity}_schema_breaking", mode="append", merge_schema=True)
            continue
        for new, old in decision["renames"].items():
            print(f"[drift] {entity} {load_date}: auto-mapped '{new}' -> '{old}'")
            df = df.withColumnRenamed(new, old)
        if decision["additive"]:
            print(f"[drift] {entity} {load_date}: new nullable columns allowed {decision['additive']}")

        df = (df.withColumn("_load_date", F.lit(load_date))
                .withColumn("_source_file", F.lit(os.path.basename(src)))
                .withColumn("_ingest_ts", F.current_timestamp()))
        mode = "append" if entity in written else "overwrite"
        write_table(df, "bronze", entity, mode=mode, merge_schema=(mode == "append"))
        written.add(entity)
        print(f"bronze.{entity:15s} +{df.count():>6} rows  ({load_date}, {fmt}, {mode})")

    assert written, f"No landed files found under {LANDING}"
    write_table(spark.createDataFrame(drift_log), "audit", "schema_drift_log")
