"""
AI Use Case #1 — Intelligent Data Quality (rules + ML anomaly detection + LLM narrative).

Why both rules AND ML?
  - Rules catch KNOWN bad patterns (null member_id, negative amount, future date). Deterministic, auditable.
  - ML (IsolationForest per CPT code) catches UNKNOWN unusual records, e.g. a 99213 office visit billed at
    40x the normal amount -> possible upcoding / fraud / unit-of-measure bug from source.
  - LLM turns the DQ log into a plain-English daily summary for the data steward (fallback: template).
"""
import json
import re

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from healthstream.llm import LLMClient

RULES = {
    "MISSING_MEMBER_ID": "member_id IS NULL",
    "NEGATIVE_BILLED": "billed_amt < 0",
    "FUTURE_SUBMIT_DATE": "submitted_date > current_date()",
    "ALLOWED_GT_BILLED": "allowed_amt > billed_amt AND billed_amt >= 0",
}
RULE_OWNERS = {  # grounding for the LLM so it doesn't invent teams
    "MISSING_MEMBER_ID": "Patient Access / Eligibility (registration workflow)",
    "NEGATIVE_BILLED": "Revenue Cycle / Billing (reversals or adjustments posted as charges)",
    "FUTURE_SUBMIT_DATE": "Source app support (date format or system-clock issue in the extract)",
    "ALLOWED_GT_BILLED": "Payer contracts team (contract rate setup)",
    "ML_BILLING_ANOMALY": "Billing Integrity / SIU",
}
BLOCKING = {"MISSING_MEMBER_ID", "NEGATIVE_BILLED", "FUTURE_SUBMIT_DATE"}  # -> quarantine


def anomaly_scores_per_group(pdf: pd.DataFrame) -> pd.DataFrame:
    """Used with Spark groupBy('cpt_code').applyInPandas -> scales to billions of rows on Databricks."""
    out = pdf[["claim_id"]].copy()
    x = np.log1p(pdf[["billed_amt"]].clip(lower=0).fillna(0).values)
    if len(pdf) < 20:
        out["anomaly_score"] = 0.0
        out["is_anomaly"] = False
        return out
    iso = IsolationForest(n_estimators=100, contamination=0.01, random_state=42).fit(x)
    out["anomaly_score"] = (-iso.score_samples(x)).round(4)  # higher = more anomalous
    out["is_anomaly"] = iso.predict(x) == -1
    return out


def summarize_dq(issue_counts: dict, total_rows: int, anomalies: int, samples: list[dict]) -> str:
    """Code computes every number; the LLM may only add a short, number-free interpretation.
    Guardrail: any LLM note containing a digit is discarded (numbers must come from the data, not the model)."""
    lines = [f"- Processed {total_rows:,} claim rows."]
    for k, v in issue_counts.items():
        action = "QUARANTINED" if k in BLOCKING else "WARN"
        lines.append(f"- {k}: {v} rows ({v / max(total_rows, 1):.2%}) -> {action}; owner: {RULE_OWNERS.get(k, 'Data steward')}")
    lines.append(f"- ML_BILLING_ANOMALY: {anomalies} claims flagged (IsolationForest per CPT) -> REVIEW; "
                 f"owner: {RULE_OWNERS['ML_BILLING_ANOMALY']}")
    report = "\n".join(lines)

    llm = LLMClient()
    if llm.available:
        note = llm.complete(
            "Here is today's hospital claims data-quality report (numbers are final, computed by code):\n"
            f"{report}\nSample anomalous claims: {json.dumps(samples, default=str)[:1200]}\n"
            "Write a 'Steward note' of at most 2 sentences: the single most important issue to fix first and why. "
            "Do NOT write any digits or numbers. Do NOT mention teams other than the owners above.",
            max_tokens=120)
        if note and not re.search(r"\d", note):
            report += f"\n- Steward note (AI): {' '.join(note.split())}"
        elif note:
            report += "\n- Steward note (AI): discarded by guardrail (model produced numbers)"
    return report
