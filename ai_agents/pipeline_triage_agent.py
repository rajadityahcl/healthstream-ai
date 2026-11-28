"""
AI Use Case #5 — Pipeline failure triage agent (deployed as an Azure Function, called by ADF on failure).

Flow:  ADF failure -> POST {pipeline, run_id} -> agent pulls activity error via ADF REST API
       -> classifies root cause (rules first, LLM for unknowns) -> suggests fix -> decides
       AUTO_RETRY / OPEN_TICKET / PAGE_ONCALL -> posts to Teams/ServiceNow -> logs to audit.pipeline_incident_log

Run locally:  python ai_agents/pipeline_triage_agent.py
"""
import json
import os
import re
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from healthstream.llm import LLMClient  # noqa: E402

KNOWN = [  # (regex, category, fix, action)
    (r"self-?hosted.*(offline|unavailable)|integration runtime.*not.*(online|available)", "SHIR_OFFLINE",
     "Self-hosted IR node in the hospital DC is offline. Restart the SHIR service / check VPN/ExpressRoute.", "PAGE_ONCALL"),
    (r"Login failed|AuthenticationFailed|401|403|expired", "AUTH_SECRET",
     "Credential rejected. Check Key Vault secret rotation and the service principal / managed identity grants.", "OPEN_TICKET"),
    (r"timeout|timed out|deadlock", "TRANSIENT",
     "Transient source contention (common during on-prem backup windows). Auto-retry with backoff.", "AUTO_RETRY"),
    (r"AnalysisException.*(cannot resolve|UNRESOLVED_COLUMN)|schema mismatch|DELTA_FAILED_TO_MERGE_FIELDS", "SCHEMA_DRIFT",
     "Upstream schema changed. Check audit.schema_drift_log; approve mapping or update the data contract.", "OPEN_TICKET"),
    (r"does not exist or not authorized|Insufficient privileges", "SNOWFLAKE_RBAC",
     "Snowflake object missing or role lacks grant. Check ROLE_ETL grants / FUTURE GRANTS on schema GOLD.", "OPEN_TICKET"),
    (r"PHI leak check failed", "COMPLIANCE",
     "De-identification check failed. Block publish, notify privacy office, inspect new note patterns.", "PAGE_ONCALL"),
    (r"OutOfMemory|Container killed|Executor lost", "CAPACITY",
     "Spark executor OOM. Increase cluster size / enable AQE / fix skewed join key.", "AUTO_RETRY"),
]


def get_adf_error(run_id: str) -> str:
    """Prod: azure-mgmt-datafactory -> activity_runs.query_by_pipeline_run(...).error.message"""
    return os.environ.get("DEMO_ERROR", "Operation on target CopyToLanding failed: ErrorCode=SqlFailedToConnect, "
                          "The Self-Hosted integration runtime node is offline")


def triage(pipeline: str, run_id: str, error: str | None = None) -> dict:
    error = error or get_adf_error(run_id)
    result = None
    for pat, cat, fix, action in KNOWN:
        if re.search(pat, error, re.IGNORECASE):
            result = {"category": cat, "suggested_fix": fix, "action": action, "method": "rules"}
            break
    if result is None:
        llm = LLMClient()
        r = llm.complete_json(
            f"An Azure Data Factory / Databricks healthcare pipeline '{pipeline}' failed.\nError:\n{error[:4000]}\n"
            'Classify. JSON: {"category": "...", "suggested_fix": "...", "action": "AUTO_RETRY|OPEN_TICKET|PAGE_ONCALL"}')
        result = {**(r or {"category": "UNKNOWN", "suggested_fix": "Manual investigation required.",
                             "action": "OPEN_TICKET"}), "method": "llm" if r else "fallback"}
    return {"pipeline": pipeline, "run_id": run_id, "error_excerpt": error[:300],
            "triaged_at": datetime.now(timezone.utc).isoformat(), **result}


# ---- Azure Function entry point (function_app.py would import this) ----
def main(req_body: dict) -> dict:
    out = triage(req_body.get("pipeline", "?"), req_body.get("run_id", "?"))
    # post_to_teams(out); create_servicenow_ticket(out)  -> omitted
    return out


if __name__ == "__main__":
    demos = [
        "The Self-Hosted integration runtime node is offline",
        "Login failed for user 'svc_adf'. Password expired",
        "AnalysisException: [UNRESOLVED_COLUMN] A column `billed_amt` cannot be resolved",
        "AssertionError: PHI leak check failed: 3 notes",
        "Snowflake: SQL compilation error: Object 'GOLD.FACT_CLAIM' does not exist or not authorized.",
    ]
    for e in demos:
        print(json.dumps(triage("pl_master_healthstream", "run-123", e), indent=2))
