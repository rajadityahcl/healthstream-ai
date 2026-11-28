"""
Load gold / AI / audit tables into Snowflake from parquet (free-tier friendly; no Spark connector needed).

Source folder = either
  - ./lakehouse            (after `python local_runner/run_all.py`)
  - a folder you downloaded from Databricks Free Edition: <volume>/export/   (layout: <layer>/<table>/*.parquet)

Prereqs: pip install "snowflake-connector-python[pandas]"
Auth (env vars):
  SNOWFLAKE_ACCOUNT=<org>-<account>   SNOWFLAKE_USER=...
  SNOWFLAKE_PASSWORD=<programmatic access token or password>    or   SNOWFLAKE_PRIVATE_KEY_FILE=rsa_key.p8
Usage:  python snowflake/load_to_snowflake.py --source lakehouse
"""
import argparse
import glob
import os

import pandas as pd

TABLES = {
    ("gold", "dim_patient"): "GOLD.DIM_PATIENT", ("gold", "dim_provider"): "GOLD.DIM_PROVIDER",
    ("gold", "dim_diagnosis"): "GOLD.DIM_DIAGNOSIS", ("gold", "dim_date"): "GOLD.DIM_DATE",
    ("gold", "fact_encounter"): "GOLD.FACT_ENCOUNTER", ("gold", "fact_claim"): "GOLD.FACT_CLAIM",
    ("gold", "ai_claim_denial_risk"): "AI.CLAIM_DENIAL_RISK", ("silver", "clinical_notes_deid"): "AI.CLINICAL_NOTES_DEID",
    ("audit", "dq_issue_log"): "AUDIT.DQ_ISSUE_LOG", ("audit", "ai_icd_review_queue"): "AUDIT.AI_ICD_REVIEW_QUEUE",
    ("silver", "encounters"): "RAW.ENCOUNTERS",
}


def connect():
    import snowflake.connector
    kw = dict(account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
              warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "WH_ETL"), database="HEALTHSTREAM",
              role=os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"))
    if os.environ.get("SNOWFLAKE_PRIVATE_KEY_FILE"):
        kw["private_key_file"] = os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]
    else:
        kw["password"] = os.environ["SNOWFLAKE_PASSWORD"]
    return snowflake.connector.connect(**kw)


def read_parquet_dir(d: str) -> pd.DataFrame:
    files = [f for f in glob.glob(f"{d}/**/*.parquet", recursive=True) if "/_" not in f.replace(d, "")]
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    for c in df.columns:  # Decimal -> float, tz-aware -> naive (clean Snowflake types)
        if df[c].dtype == object and len(df[c].dropna()) and type(df[c].dropna().iloc[0]).__name__ == "Decimal":
            df[c] = df[c].astype(float)
        if hasattr(df[c].dtype, "tz") and df[c].dt.tz is not None:
            df[c] = df[c].dt.tz_localize(None)
    df.columns = [c.upper() for c in df.columns]
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="lakehouse")
    a = ap.parse_args()
    from snowflake.connector.pandas_tools import write_pandas
    con = connect()
    cur = con.cursor()
    for s in ["GOLD", "AI", "AUDIT", "RAW"]:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS HEALTHSTREAM.{s}")
    for (layer, t), target in TABLES.items():
        d = os.path.join(a.source, layer, t)
        if not os.path.isdir(d):
            print(f"skip {target} (no {d})")
            continue
        df = read_parquet_dir(d)
        schema, table = target.split(".")
        ok, _, n, _ = write_pandas(con, df, table, schema=schema, auto_create_table=True, overwrite=True,
                                   quote_identifiers=False, use_logical_type=True)
        print(f"{'loaded' if ok else 'FAILED'} {target:28s} {n:>8,} rows")
    cur.execute("""CREATE OR REPLACE VIEW HEALTHSTREAM.GOLD.VW_FACT_CLAIM_AI AS
                   SELECT f.*, r.DENIAL_RISK_SCORE, r.RISK_BAND, r.MODEL_VERSION
                   FROM HEALTHSTREAM.GOLD.FACT_CLAIM f LEFT JOIN HEALTHSTREAM.AI.CLAIM_DENIAL_RISK r USING (CLAIM_ID)""")
    print("view GOLD.VW_FACT_CLAIM_AI created")
    con.close()


if __name__ == "__main__":
    main()
