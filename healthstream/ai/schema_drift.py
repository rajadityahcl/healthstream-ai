"""
AI Use Case #4 — Schema drift agent (the #1 cause of 2 a.m. pipeline failures after migrations).

Compares an incoming file schema against the data contract for that entity and decides:
  - RENAME   : unknown column that is very similar to a missing expected column -> auto-map (e.g. billed_amount -> billed_amt)
  - ADDITIVE : brand-new column -> allow via Delta schema evolution (mergeSchema), nullable, notify owners
  - BREAKING : expected required column missing with no match -> quarantine batch, alert
Similarity: difflib locally; LLM (if configured) adds semantic reasoning ("amt" == "amount").
"""
import difflib
import json

from healthstream.llm import LLMClient

CONTRACTS = {
    "claims": ["claim_id", "encounter_id", "patient_id", "member_id", "payer", "cpt_code", "icd10_code",
               "billed_amt", "allowed_amt", "claim_status", "submitted_date"],
}
REQUIRED = {"claims": {"claim_id", "encounter_id", "patient_id", "billed_amt", "claim_status"}}


def detect_drift(entity: str, incoming_cols: list[str]) -> dict:
    expected = CONTRACTS.get(entity)
    if not expected:
        return {"status": "NO_CONTRACT", "renames": {}, "additive": [], "breaking": []}
    missing = [c for c in expected if c not in incoming_cols]
    extra = [c for c in incoming_cols if c not in expected and not c.startswith("_")]
    renames, additive = {}, []
    for col in extra:
        match = difflib.get_close_matches(col, missing, n=1, cutoff=0.75)
        if match:
            renames[col] = match[0]
            missing.remove(match[0])
        else:
            additive.append(col)

    llm = LLMClient()
    if llm.available and (additive or missing):
        r = llm.complete_json(
            f"Data contract columns missing: {missing}. New unknown columns: {additive}. "
            'Which new columns are renames of missing ones? JSON: {"renames": {"new": "old"}}')
        for new, old in (r or {}).get("renames", {}).items():
            if new in additive and old in missing:
                renames[new] = old
                additive.remove(new)
                missing.remove(old)

    breaking = [c for c in missing if c in REQUIRED.get(entity, set())]
    status = "BREAKING" if breaking else ("DRIFT_AUTO_RESOLVED" if (renames or additive) else "OK")
    return {"status": status, "renames": renames, "additive": additive, "breaking": breaking,
            "missing_optional": [c for c in missing if c not in breaking]}


if __name__ == "__main__":
    print(json.dumps(detect_drift("claims", CONTRACTS["claims"][:-4] + ["billed_amount", "allowed_amt",
                                                                       "claim_status", "submitted_date",
                                                                       "telehealth_flag"]), indent=2))
