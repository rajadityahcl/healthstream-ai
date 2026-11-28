"""
Run the whole platform locally, end to end (no Azure/Snowflake account needed):
  generate synthetic EHR -> bronze (drift agent) -> silver (AI DQ, PHI, ICD mapping) -> gold star schema
  -> denial-risk ML -> publish to "Snowflake" (DuckDB) -> text-to-SQL agent -> triage agent demo

python local_runner/run_all.py [--patients 2000]
"""
import argparse
import os
import runpy
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NB = ROOT / "databricks" / "notebooks"
STEPS = ["01_bronze_ingest", "02_silver_ai_data_quality", "03_silver_phi_deidentify",
         "04_silver_ai_icd10_mapping", "05_gold_existing_star_schema", "06_gold_ai_claim_denial_risk",
         "07_publish_to_snowflake"]


def banner(t):
    print(f"\n{'=' * 90}\n  {t}\n{'=' * 90}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--patients", type=int, default=2000)
    a = ap.parse_args()
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT))
    for d in ["lakehouse", "landing"]:
        shutil.rmtree(ROOT / d, ignore_errors=True)
    (ROOT / "snowflake_sim.duckdb").unlink(missing_ok=True)

    banner("00 · Simulate on-prem SQL Server extract (ADF Copy -> ADLS landing)")
    subprocess.run([sys.executable, "data_generator/generate_synthetic_ehr.py", "--out", "landing",
                    "--patients", str(a.patients)], check=True)

    for s in STEPS:
        banner(s)
        t = time.time()
        runpy.run_path(str(NB / f"{s}.py"), run_name="__main__")
        print(f"  ✓ {s} done in {time.time() - t:.1f}s")

    sys.argv = [sys.argv[0]]  # agents read their own CLI args
    banner("08 · Text-to-SQL agent over Snowflake gold (DuckDB locally)")
    runpy.run_path(str(ROOT / "ai_agents" / "text_to_sql_agent.py"), run_name="__main__")
    banner("09 · Pipeline failure triage agent")
    runpy.run_path(str(ROOT / "ai_agents" / "pipeline_triage_agent.py"), run_name="__main__")


if __name__ == "__main__":
    main()
