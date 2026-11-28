"""
Load the synthetic EHR (batch 1) into the "on-prem" source database so ADF has something to extract.

Works for both:
  - SQL Server Developer/Express on your laptop (true hybrid demo with the Self-hosted IR)
  - Azure SQL Database free offer (cloud stand-in for on-prem)

Prereqs: pip install sqlalchemy pyodbc   +  Microsoft ODBC Driver 18 for SQL Server
Usage:
  python onprem_source/load_to_sql.py --server localhost --database HospitalEDW --user sa --password '***'
  python onprem_source/load_to_sql.py --server myserver.database.windows.net --database HospitalEDW --user sqladmin --password '***'
  add --simulate-day2 later to push new/changed rows + schema drift and test incremental loads
"""
import argparse
import urllib.parse
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import create_engine, text

TABLES = {  # csv -> (schema, table)
    "patients": ("dbo", "patients"), "providers": ("dbo", "providers"), "encounters": ("dbo", "encounters"),
    "claims": ("dbo", "claims"), "clinical_notes": ("dbo", "clinical_notes"), "ref_icd10": ("edw", "dim_diagnosis"),
}

SETUP_SQL = [
    "IF SCHEMA_ID('edw') IS NULL EXEC('CREATE SCHEMA edw')",
    "IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl')",
    """IF OBJECT_ID('etl.watermark') IS NULL CREATE TABLE etl.watermark (
         table_name VARCHAR(100) PRIMARY KEY, watermark_column VARCHAR(100),
         last_watermark DATETIME2 NOT NULL DEFAULT '1900-01-01')""",
    """MERGE etl.watermark t USING (VALUES ('dbo.patients'),('dbo.encounters'),('dbo.claims'),('dbo.clinical_notes')) s(n)
         ON t.table_name = s.n WHEN NOT MATCHED THEN INSERT (table_name, watermark_column) VALUES (s.n, 'last_updated');""",
    """CREATE OR ALTER PROCEDURE etl.usp_update_watermark @table_name VARCHAR(100), @new_wm DATETIME2 AS
         BEGIN UPDATE etl.watermark SET last_watermark = @new_wm WHERE table_name = @table_name; END""",
]


def engine(a):
    odbc = (f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={a.server};DATABASE={a.database};"
            f"UID={a.user};PWD={a.password};Encrypt=yes;TrustServerCertificate={'yes' if a.trust_cert else 'no'}")
    return create_engine("mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(odbc), fast_executemany=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--database", default="HospitalEDW")
    ap.add_argument("--user", required=True)
    ap.add_argument("--password", required=True)
    ap.add_argument("--landing", default="landing")
    ap.add_argument("--trust-cert", action="store_true", help="use for local SQL Server with self-signed cert")
    ap.add_argument("--simulate-day2", action="store_true", help="append batch 2 claims (drift) with a new last_updated")
    a = ap.parse_args()
    eng = engine(a)
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    with eng.begin() as c:
        for stmt in SETUP_SQL:
            c.execute(text(stmt))

    if a.simulate_day2:
        b2 = pd.read_csv(f"{a.landing}/batch_2026_11_02/claims.csv")
        b2["last_updated"] = now
        with eng.begin() as c:
            # upstream app upgrade: column renamed + new column added (exercises the drift agent end-to-end)
            c.execute(text("IF COL_LENGTH('dbo.claims','billed_amount') IS NULL EXEC sp_rename 'dbo.claims.billed_amt', 'billed_amount', 'COLUMN'"))
            c.execute(text("IF COL_LENGTH('dbo.claims','telehealth_flag') IS NULL ALTER TABLE dbo.claims ADD telehealth_flag VARCHAR(1)"))
        b2.to_sql("claims", eng, schema="dbo", if_exists="append", index=False, chunksize=1000)
        print(f"day-2: appended {len(b2)} claims with telehealth_flag + billed_amount")
        return

    for csv, (schema, table) in TABLES.items():
        df = pd.read_csv(f"{a.landing}/batch_2026_11_01/{csv}.csv")
        # note: encounters.true_icd10 is an evaluation-only column (lets notebook 04 measure AI accuracy)
        if "last_updated" in df.columns:
            df = df.drop(columns=["last_updated"])
        df["last_updated"] = now
        df.to_sql(table, eng, schema=schema, if_exists="replace", index=False, chunksize=1000)
        print(f"loaded {schema}.{table:15s} {len(df):>7,} rows")


if __name__ == "__main__":
    main()
