import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import pytest
from healthstream.ai.phi import deidentify
from healthstream.ai.schema_drift import detect_drift, CONTRACTS
from healthstream.ai.icd_mapper import ICDMapper
from ai_agents.text_to_sql_agent import guard
from ai_agents.pipeline_triage_agent import triage


def test_phi_masking_removes_identifiers():
    out, c = deidentify("Pt John Smith MRN 1234567 call (860) 555-1234 SSN 123-45-6789 j@x.com", ["John", "Smith"])
    for leak in ["John", "Smith", "555-1234", "123-45-6789", "j@x.com", "1234567"]:
        assert leak not in out
    assert c["NAME"] == 2 and c["SSN"] == 1


def test_schema_drift_rename_and_additive():
    cols = [c if c != "billed_amt" else "billed_amount" for c in CONTRACTS["claims"]] + ["telehealth_flag"]
    d = detect_drift("claims", cols)
    assert d["renames"] == {"billed_amount": "billed_amt"} and d["additive"] == ["telehealth_flag"]
    assert d["status"] == "DRIFT_AUTO_RESOLVED"


def test_schema_drift_breaking():
    d = detect_drift("claims", [c for c in CONTRACTS["claims"] if c != "claim_id"])
    assert d["status"] == "BREAKING" and "claim_id" in d["breaking"]


def test_icd_mapper_basic():
    hist = pd.DataFrame({"diagnosis_text": ["HTN", "high blood pressure", "T2DM", "type II diabetes"],
                         "icd10_code": ["I10", "I10", "E11.9", "E11.9"]})
    ref = pd.DataFrame({"icd10_code": ["I10", "E11.9"],
                        "icd10_description": ["Essential hypertension", "Type 2 diabetes mellitus"]})
    r = ICDMapper().fit(hist, ref).predict(pd.Series(["high blod pressure", "type 2 diabetes"]))
    assert list(r.predicted_icd10) == ["I10", "E11.9"]


@pytest.mark.parametrize("sql", ["DELETE FROM GOLD.FACT_CLAIM", "SELECT * FROM AUDIT.DQ_ISSUE_LOG",
                                 "SELECT 1; DROP TABLE GOLD.FACT_CLAIM"])
def test_sql_guard_blocks(sql):
    with pytest.raises(ValueError):
        guard(sql)


def test_sql_guard_adds_limit():
    assert guard("SELECT payer FROM GOLD.FACT_CLAIM").endswith("LIMIT 100")


def test_triage_rules():
    assert triage("p", "r", "The Self-Hosted integration runtime node is offline")["action"] == "PAGE_ONCALL"
