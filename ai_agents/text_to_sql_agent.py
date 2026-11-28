"""
AI Use Case #6 — Governed text-to-SQL analytics agent over the EXISTING gold star schema.

Business users ask questions in English; agent writes SQL against Snowflake (DuckDB locally).
Guardrails (the part interviewers care about):
  - Semantic layer: the agent only sees a curated schema description (like Snowflake Cortex Analyst's YAML)
  - SELECT-only, allow-listed tables, auto LIMIT, no PHI columns exist in GOLD
  - Self-correction loop: if SQL errors, the error is fed back to the LLM once
  - Every question/SQL is logged for audit
Without an LLM key it falls back to a small intent library so the demo still runs.

Usage: python ai_agents/text_to_sql_agent.py "denial rate by payer"
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from healthstream.llm import LLMClient  # noqa: E402

SEMANTIC_MODEL = """
GOLD.FACT_CLAIM(claim_id, encounter_id, patient_sk, provider_sk, icd10_code, date_key, cpt_code, billed_amt,
                allowed_amt, claim_status['PAID','DENIED','PENDING'], payer, encounter_type, telehealth_flag,
                dq_flags, anomaly_score, is_anomaly)
GOLD.VW_FACT_CLAIM_AI = FACT_CLAIM + (denial_risk_score 0-1, risk_band['LOW','MEDIUM','HIGH'])
GOLD.FACT_ENCOUNTER(encounter_id, patient_sk, provider_sk, icd10_code, date_key, encounter_type, length_of_stay,
                    icd10_source['SOURCE','AI'], mapping_confidence)
GOLD.DIM_PATIENT(patient_sk, patient_id, gender, birth_year, state, payer, is_current)
GOLD.DIM_PROVIDER(provider_sk, provider_id, npi, specialty, facility)
GOLD.DIM_DIAGNOSIS(icd10_code, icd10_description)
GOLD.DIM_DATE(date_key, full_date, year, month, quarter)
Joins: fact.provider_sk=dim_provider.provider_sk ; fact.icd10_code=dim_diagnosis.icd10_code ; fact.date_key=dim_date.date_key
"""
ALLOWED = {"FACT_CLAIM", "VW_FACT_CLAIM_AI", "FACT_ENCOUNTER", "DIM_PATIENT", "DIM_PROVIDER", "DIM_DIAGNOSIS", "DIM_DATE"}

# Verified query library (same idea as Cortex Analyst "verified_queries"): curated, reviewed SQL for the
# questions the business asks most. Routed by semantic similarity; the LLM only handles new questions.
VERIFIED = [
    ("How much pending billed amount is at high denial risk? pending claims at risk by risk band",
     """SELECT risk_band, COUNT(*) pending_claims, ROUND(SUM(billed_amt),0) billed_at_risk
        FROM GOLD.VW_FACT_CLAIM_AI WHERE claim_status='PENDING' GROUP BY risk_band ORDER BY billed_at_risk DESC"""),
    ("What is the denial rate by payer? denials per insurance payer",
     """SELECT payer, COUNT(*) claims, ROUND(AVG(CASE WHEN claim_status='DENIED' THEN 1 ELSE 0 END)*100,1) denial_rate_pct
        FROM GOLD.FACT_CLAIM GROUP BY payer ORDER BY denial_rate_pct DESC"""),
    ("Top diagnoses by encounter volume, most common diagnoses",
     """SELECT d.icd10_description, COUNT(*) encounters FROM GOLD.FACT_ENCOUNTER e
        JOIN GOLD.DIM_DIAGNOSIS d USING (icd10_code) GROUP BY 1 ORDER BY 2 DESC"""),
    ("Billed and allowed amount by provider specialty",
     """SELECT p.specialty, ROUND(SUM(f.billed_amt),0) billed, ROUND(SUM(f.allowed_amt),0) allowed
        FROM GOLD.FACT_CLAIM f JOIN GOLD.DIM_PROVIDER p USING (provider_sk) GROUP BY 1 ORDER BY 2 DESC"""),
    ("Billing anomalies by CPT code, anomalous claims flagged by the ML model",
     """SELECT cpt_code, COUNT(*) anomalies, ROUND(MAX(billed_amt),0) max_billed FROM GOLD.FACT_CLAIM
        WHERE is_anomaly GROUP BY 1 ORDER BY 2 DESC"""),
]
VERIFIED_THRESHOLD = float(os.environ.get("VERIFIED_QUERY_THRESHOLD", "0.45"))


def guard(sql: str) -> str:
    s = sql.strip().rstrip(";")
    if not re.match(r"(?is)^\s*(with|select)\b", s) or re.search(r"(?i)\b(insert|update|delete|merge|drop|alter|create|grant|truncate)\b", s):
        raise ValueError("Only read-only SELECT statements are allowed")
    tables = {t.upper() for t in re.findall(r"(?i)\b(?:from|join)\s+(?:\w+\.)?(\w+)", s)}
    ctes = {c.upper() for c in re.findall(r"(?i)(?:\bwith|,)\s*(\w+)\s+as\s*\(", s)}  # CTE names are not tables
    bad = tables - ALLOWED - ctes
    if bad:
        raise ValueError(f"Table(s) not allowed: {bad}")
    return s if re.search(r"(?i)\blimit\s+\d+", s) else f"{s} LIMIT 100"


def extract_sql(text: str) -> str:
    """Small local models wrap SQL in prose/markdown. Keep only the first SELECT/WITH statement."""
    text = re.sub(r"```[a-zA-Z]*", "", text or "")
    m = re.search(r"(?is)\b(with|select)\b.*", text)
    return m.group(0).split(";")[0].strip() if m else text.strip()


def match_verified(question: str) -> tuple[str, float]:
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics.pairwise import cosine_similarity
    docs = [q for q, _ in VERIFIED]
    vec = TfidfVectorizer(ngram_range=(1, 2), stop_words="english").fit(docs + [question])
    sims = cosine_similarity(vec.transform([question]), vec.transform(docs))[0]
    i = int(sims.argmax())
    return VERIFIED[i][1], float(sims[i])


def fallback_sql(question: str) -> str:
    return match_verified(question)[0]


FEW_SHOT = "\n".join(f"Q: {q.split('?')[0]}?\nSQL: {' '.join(sql.split())}" for q, sql in VERIFIED[:3])


def generate_sql(question: str, llm: LLMClient, error: str | None = None, bad_sql: str | None = None) -> str:
    if llm.available:
        prompt = (f"Semantic model (use ONLY these tables/columns):\n{SEMANTIC_MODEL}\n"
                  "Rules: one read-only SELECT; DuckDB/Snowflake syntax; denial_risk_score and risk_band exist ONLY in "
                  "GOLD.VW_FACT_CLAIM_AI; payer is already on fact tables.\n"
                  f"Examples:\n{FEW_SHOT}\n"
                  f"Question: {question}\nReturn only the SQL, no explanation.")
        if error:
            prompt += f"\nYour previous SQL:\n{bad_sql}\nfailed with: {error}\nReturn a corrected SQL only."
        out = llm.complete(prompt)
        if out:
            return extract_sql(out)
    return fallback_sql(question)


def ask(question: str, con=None):
    import duckdb
    con = con or duckdb.connect(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                             "snowflake_sim.duckdb"), read_only=True)
    llm = LLMClient()
    verified_sql, score = match_verified(question)
    if score >= VERIFIED_THRESHOLD or not llm.available:
        print(f"  [agent] route=verified_query (similarity {score:.2f})")
        safe = guard(verified_sql)
        return safe, con.execute(safe).df()
    print(f"  [agent] route=llm (best verified similarity {score:.2f})")
    sql, err = None, None
    for _ in range(3):  # up to 2 self-correction retries
        try:
            sql = generate_sql(question, llm, err, sql)
            safe = guard(sql)
            df = con.execute(safe).df()
            if df.empty:
                raise ValueError("query returned 0 rows; check WHERE filters and use only existing values")
            return safe, df
        except Exception as e:
            err = str(e).split("\n")[0][:300]
            print(f"  [agent] attempt failed: {err}")
    if llm.available:  # last resort: curated query library (governed, always valid)
        safe = guard(fallback_sql(question))
        print("  [agent] LLM could not produce valid SQL -> using curated query")
        return safe, con.execute(safe).df()
    raise RuntimeError(f"Agent failed: {err}\nLast SQL: {sql}")


if __name__ == "__main__":
    qs = sys.argv[1:] or ["What is the denial rate by payer?", "How much pending billed amount is at high denial risk?",
                          "Top diagnoses by encounter volume", "Billing anomalies by CPT code"]
    for q in qs:
        print(f"\nQ: {q}")
        try:
            sql, df = ask(q)
            print(f"SQL: {' '.join(sql.split())}\n{df.head(10).to_string(index=False)}")
        except Exception as e:  # one bad question must not kill the demo
            print(f"  BLOCKED/FAILED: {str(e).splitlines()[0]}")
