"""
AI Use Case #2 — PHI detection & de-identification in free-text clinical notes (HIPAA Safe Harbor).

Layered approach (what you'd say in an interview):
  1. Deterministic regex for structured identifiers (SSN, phone, email, MRN, dates)  -> cheap, auditable
  2. Known-entity masking: names we already hold in dim_patient / dim_provider        -> high recall on names
  3. Optional NER model (Microsoft Presidio / spaCy / Azure AI Language PII / Cortex) -> catches the rest
Output keeps a PHI-entity count per note so compliance can audit what was removed.
"""
import re

PATTERNS = {
    "SSN": re.compile(r"\b\d{3}-\d{2}-\d{4}\b"),
    "PHONE": re.compile(r"\(?\b\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}\b"),
    "EMAIL": re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.]+\b"),
    "MRN": re.compile(r"\bMRN\s*\d{5,10}\b", re.IGNORECASE),
    "DATE": re.compile(r"\b\d{4}-\d{2}-\d{2}\b"),
}


def deidentify(text: str, known_names: list[str] | None = None) -> tuple[str, dict]:
    if text is None:
        return None, {}
    counts: dict[str, int] = {}
    out = text
    for label, pat in PATTERNS.items():
        out, n = pat.subn(f"[{label}]", out)
        if n:
            counts[label] = n
    for name in known_names or []:
        if name and len(name) > 1:
            out, n = re.subn(rf"\b{re.escape(name)}\b", "[NAME]", out)
            if n:
                counts["NAME"] = counts.get("NAME", 0) + n
    return out, counts


def try_presidio(text: str) -> str | None:
    """Optional upgrade path: pip install presidio-analyzer presidio-anonymizer && python -m spacy download en_core_web_lg"""
    try:
        from presidio_analyzer import AnalyzerEngine
        from presidio_anonymizer import AnonymizerEngine
        res = AnalyzerEngine().analyze(text=text, language="en")
        return AnonymizerEngine().anonymize(text=text, analyzer_results=res).text
    except Exception:
        return None
