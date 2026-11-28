# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Publish Gold → **Snowflake** (serving layer for BI, Cortex AI, text-to-SQL agent)
# MAGIC - Databricks: Spark Snowflake connector (key-pair auth from Key Vault secret scope)
# MAGIC - Alternatives to mention: ADF Copy activity to Snowflake, or Snowflake reading Delta via **Iceberg/external tables**
# MAGIC - Local demo: writes to DuckDB (`snowflake_sim.duckdb`) so the SQL + agents can be tested offline

# COMMAND ----------
import os, sys
_p = os.getcwd()
while _p != "/" and not os.path.isdir(os.path.join(_p, "healthstream")):
    _p = os.path.dirname(_p)
sys.path.insert(0, _p)

from healthstream.env import get_spark, read_table, IS_DATABRICKS, get_secret, PROJECT_ROOT, VOLUME_ROOT

spark = get_spark()
TABLES = {  # lakehouse layer.table -> Snowflake schema.table
    ("gold", "dim_patient"): "GOLD.DIM_PATIENT", ("gold", "dim_provider"): "GOLD.DIM_PROVIDER",
    ("gold", "dim_diagnosis"): "GOLD.DIM_DIAGNOSIS", ("gold", "dim_date"): "GOLD.DIM_DATE",
    ("gold", "fact_encounter"): "GOLD.FACT_ENCOUNTER", ("gold", "fact_claim"): "GOLD.FACT_CLAIM",
    ("gold", "ai_claim_denial_risk"): "AI.CLAIM_DENIAL_RISK", ("silver", "clinical_notes_deid"): "AI.CLINICAL_NOTES_DEID",
    ("audit", "dq_issue_log"): "AUDIT.DQ_ISSUE_LOG", ("silver", "encounters"): "RAW.ENCOUNTERS", ("audit", "ai_icd_review_queue"): "AUDIT.AI_ICD_REVIEW_QUEUE",
}

# COMMAND ----------
def export_for_manual_load():
    """Fallback (e.g. Free Edition outbound internet blocked): write parquet to the Volume, download it,
    then run snowflake/load_to_snowflake.py --source <folder> from your laptop."""
    for (layer, t), target in TABLES.items():
        read_table(layer, t).coalesce(1).write.mode("overwrite").parquet(f"{VOLUME_ROOT}/export/{layer}/{t}")
    print(f"Exported to {VOLUME_ROOT}/export/ -> download via Catalog Explorer or `databricks fs cp -r`")


def publish_direct():
    """Spark Snowflake connector, key-pair auth from the secret scope."""
    sf = {"sfURL": get_secret("snowflake-url", "<org>-<account>.snowflakecomputing.com"), "sfUser": "SVC_DATABRICKS",
          "pem_private_key": get_secret("snowflake-svc-databricks-pk"), "sfDatabase": "HEALTHSTREAM",
          "sfWarehouse": "WH_ETL", "sfRole": "ROLE_ETL"}
    if not sf["pem_private_key"]:
        raise RuntimeError("secret snowflake-svc-databricks-pk not configured")
    for (layer, t), target in TABLES.items():
        schema, table = target.split(".")
        (read_table(layer, t).write.format("snowflake").options(**sf, sfSchema=schema)
            .option("dbtable", table).mode("overwrite").save())


if IS_DATABRICKS:
    try:
        publish_direct()
    except Exception as e:
        print(f"[publish] direct Snowflake write unavailable ({str(e)[:120]}) -> exporting parquet instead")
        export_for_manual_load()
else:
    import duckdb
    con = duckdb.connect(str(PROJECT_ROOT / "snowflake_sim.duckdb"))
    for s in ["GOLD", "AI", "AUDIT", "RAW"]:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")
    for (layer, t), target in TABLES.items():
        pdf = read_table(layer, t).toPandas()
        con.register("tmp", pdf)
        con.execute(f"CREATE OR REPLACE TABLE {target} AS SELECT * FROM tmp")
        con.unregister("tmp")
        print(f"published {target:28s} {len(pdf):>8,} rows")
    # AI view joins side table onto the existing fact (mirrors snowflake/03_ai_extensions.sql)
    con.execute("""CREATE OR REPLACE VIEW GOLD.VW_FACT_CLAIM_AI AS
                   SELECT f.*, r.denial_risk_score, r.risk_band FROM GOLD.FACT_CLAIM f
                   LEFT JOIN AI.CLAIM_DENIAL_RISK r USING (claim_id)""")
    con.close()
