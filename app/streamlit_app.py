"""
HealthStream AI — dashboard over the gold layer.

Data source (auto-detected):
  0. Streamlit in Snowflake (active Snowpark session; database HEALTHSTREAM)
  1. Snowflake, if [snowflake] secrets are configured (.streamlit/secrets.toml or Streamlit Cloud secrets)
  2. ./snowflake_sim.duckdb  (written by `python local_runner/run_all.py`)
  3. app/demo_data/*.parquet (small synthetic snapshot committed for the public demo; any DuckDB version)

Run:  streamlit run app/streamlit_app.py
"""
import os
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

st.set_page_config(page_title="HealthStream AI", page_icon="🏥", layout="wide")
_V = tuple(int(x) for x in st.__version__.split(".")[:2])
W = {"width": "stretch"} if _V >= (1, 48) else {"use_container_width": True}  # SiS may run an older Streamlit


# ----------------------------------------------------------------------------- data access
def has_snowflake_secrets() -> bool:
    try:
        return "snowflake" in st.secrets
    except Exception:  # no secrets file at all
        return False


def snowflake_session():
    """Inside Streamlit in Snowflake the app already has an authenticated Snowpark session."""
    try:
        from snowflake.snowpark.context import get_active_session
        return get_active_session()
    except Exception:
        return None


@st.cache_resource
def connect():
    sis = snowflake_session()
    if sis is not None:
        sis.sql("USE DATABASE HEALTHSTREAM").collect()
        return "Snowflake (Streamlit in Snowflake)", sis
    if has_snowflake_secrets():
        import snowflake.connector
        cfg = dict(st.secrets["snowflake"])
        if "private_key" in cfg:
            from cryptography.hazmat.primitives import serialization
            key = serialization.load_pem_private_key(cfg.pop("private_key").encode(), password=None)
            cfg["private_key"] = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                                   serialization.NoEncryption())
        return "Snowflake", snowflake.connector.connect(**cfg)
    import duckdb
    local = ROOT / "snowflake_sim.duckdb"          # written by local_runner/run_all.py
    if local.exists():
        try:
            return f"DuckDB ({local.name})", duckdb.connect(str(local), read_only=True)
        except Exception as e:  # e.g. file written by a newer DuckDB version
            st.sidebar.warning(f"Could not open {local.name} ({str(e)[:60]}...). Using bundled demo data.")
    demo = ROOT / "app" / "demo_data"               # version-independent parquet snapshot (synthetic)
    if demo.exists():
        con = duckdb.connect()
        for f in sorted(demo.glob("*.parquet")):
            schema, table = f.stem.split("__")
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            con.execute(f"CREATE TABLE {schema}.{table} AS SELECT * FROM read_parquet('{f.as_posix()}')")
        con.execute("""CREATE VIEW GOLD.VW_FACT_CLAIM_AI AS
                       SELECT f.*, r.denial_risk_score, r.risk_band FROM GOLD.FACT_CLAIM f
                       LEFT JOIN AI.CLAIM_DENIAL_RISK r USING (claim_id)""")
        return "DuckDB (bundled demo data)", con
    st.error("No data found. Run `python local_runner/run_all.py` first.")
    st.stop()


SOURCE, CON = connect()


@st.cache_data(ttl=600, show_spinner=False)
def q(sql: str) -> pd.DataFrame:
    if SOURCE.startswith("Snowflake (Streamlit"):
        df = CON.sql(sql).to_pandas()
    elif SOURCE == "Snowflake":
        cur = CON.cursor()
        cur.execute(sql)
        df = cur.fetch_pandas_all()
    else:
        df = CON.execute(sql).df()
    df.columns = [c.lower() for c in df.columns]
    for c in df.columns:  # Snowflake NUMBER(p,s) can arrive as Decimal objects -> charts need floats
        if df[c].dtype == object and len(df[c].dropna()) and type(df[c].dropna().iloc[0]).__name__ == "Decimal":
            df[c] = df[c].astype(float)
    return df


def safe(sql: str) -> pd.DataFrame:
    try:
        return q(sql)
    except Exception as e:  # table may not exist in every source
        st.info(f"Not available in this data source: {str(e).splitlines()[0][:120]}")
        return pd.DataFrame()


def money(x) -> str:
    return f"${x:,.0f}"


# ----------------------------------------------------------------------------- sidebar
st.sidebar.title("🏥 HealthStream AI")
st.sidebar.caption("AI injected into an existing healthcare data model")
page = st.sidebar.radio("View", ["Overview", "Data quality", "AI ICD-10 coding", "Denial-risk worklist",
                                 "PHI de-identification", "Ask your data", "Architecture"])
st.sidebar.divider()
st.sidebar.markdown(f"**Data source:** {SOURCE}")
st.sidebar.caption("100% synthetic data. No real patients.")
st.sidebar.markdown("[GitHub repo](https://github.com/rajadityahcl/healthstream-ai)")

# ----------------------------------------------------------------------------- pages
if page == "Overview":
    st.title("Claims overview")
    k = q("""SELECT COUNT(*) claims, SUM(billed_amt) billed, SUM(allowed_amt) allowed,
                    AVG(CASE WHEN claim_status='DENIED' THEN 1.0 ELSE 0 END) denial_rate,
                    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) anomalies
             FROM GOLD.FACT_CLAIM""").iloc[0]
    hr = q("""SELECT COUNT(*) n, COALESCE(SUM(billed_amt),0) amt FROM GOLD.VW_FACT_CLAIM_AI
              WHERE claim_status='PENDING' AND risk_band='HIGH'""").iloc[0]
    c = st.columns(5)
    c[0].metric("Claims", f"{int(k.claims):,}")
    c[1].metric("Billed", money(k.billed))
    c[2].metric("Denial rate", f"{k.denial_rate:.1%}")
    c[3].metric("High-risk pending", f"{int(hr.n):,}", money(hr.amt), delta_color="off")
    c[4].metric("Billing anomalies (ML)", f"{int(k.anomalies):,}")

    left, right = st.columns(2)
    by_payer = q("""SELECT payer, AVG(CASE WHEN claim_status='DENIED' THEN 1.0 ELSE 0 END) denial_rate, COUNT(*) claims
                    FROM GOLD.FACT_CLAIM GROUP BY payer""")
    left.subheader("Denial rate by payer")
    left.altair_chart(alt.Chart(by_payer).mark_bar().encode(
        x=alt.X("denial_rate:Q", axis=alt.Axis(format="%"), title="Denial rate"),
        y=alt.Y("payer:N", sort="-x", title=None), tooltip=["payer", alt.Tooltip("denial_rate", format=".1%"), "claims"]),
        **W)
    bands = q("""SELECT risk_band, claim_status, COUNT(*) claims FROM GOLD.VW_FACT_CLAIM_AI GROUP BY 1, 2""")
    right.subheader("Claims by AI risk band")
    right.altair_chart(alt.Chart(bands).mark_bar().encode(
        x=alt.X("risk_band:N", sort=["LOW", "MEDIUM", "HIGH"], title="Risk band"), y=alt.Y("claims:Q"),
        color=alt.Color("claim_status:N", title="Status"), tooltip=["risk_band", "claim_status", "claims"]),
        **W)

    st.subheader("Billed vs allowed by specialty")
    spec = q("""SELECT p.specialty, SUM(f.billed_amt) billed, SUM(f.allowed_amt) allowed
                FROM GOLD.FACT_CLAIM f JOIN GOLD.DIM_PROVIDER p ON f.provider_sk = p.provider_sk GROUP BY 1""")
    st.altair_chart(alt.Chart(spec.melt("specialty", var_name="measure", value_name="amount")).mark_bar().encode(
        x=alt.X("specialty:N", title=None), y=alt.Y("amount:Q", title="USD"), xOffset="measure:N",
        color=alt.Color("measure:N", title=None), tooltip=["specialty", "measure", alt.Tooltip("amount", format=",.0f")]),
        **W)

elif page == "Data quality":
    st.title("Data quality: rules + ML anomaly detection")
    st.caption("Rules catch known problems (quarantined before silver). IsolationForest per CPT code flags unusual billing.")
    dq = q("SELECT rule, severity, COUNT(*) n FROM AUDIT.DQ_ISSUE_LOG GROUP BY 1, 2 ORDER BY n DESC")
    c = st.columns(3)
    c[0].metric("Quarantined (blocking rules)", int(dq[dq.severity == "BLOCKING"].n.sum()))
    c[1].metric("Sent to review (ML)", int(dq[dq.severity == "REVIEW"].n.sum()))
    c[2].metric("Rules triggered", int(dq.rule.nunique()))
    st.altair_chart(alt.Chart(dq).mark_bar().encode(
        x=alt.X("n:Q", title="Rows"), y=alt.Y("rule:N", sort="-x", title=None),
        color=alt.Color("severity:N", scale=alt.Scale(domain=["BLOCKING", "REVIEW", "WARN"],
                                                       range=["#d62728", "#ff7f0e", "#bcbd22"])),
        tooltip=["rule", "severity", "n"]), **W)
    st.subheader("Top billing anomalies")
    st.dataframe(q("""SELECT claim_id, cpt_code, payer, billed_amt, ROUND(anomaly_score, 3) anomaly_score
                      FROM GOLD.FACT_CLAIM WHERE is_anomaly ORDER BY anomaly_score DESC LIMIT 25"""),
                 **W, hide_index=True)

elif page == "AI ICD-10 coding":
    st.title("AI ICD-10 coding of free-text diagnoses")
    st.caption("kNN on historically coded text → LLM re-rank for low confidence → human review queue")
    src = q("SELECT icd10_source, COUNT(*) n FROM GOLD.FACT_ENCOUNTER GROUP BY 1")
    status = q("""SELECT mapping_status, COUNT(*) n FROM GOLD.FACT_ENCOUNTER
                  WHERE icd10_source = 'AI' GROUP BY 1""")
    c = st.columns(4)
    c[0].metric("Coded by source system", int(src[src.icd10_source == "SOURCE"].n.sum()))
    c[1].metric("Coded by AI", int(src[src.icd10_source == "AI"].n.sum()))
    for i, s in enumerate(["AUTO_ACCEPTED", "NEEDS_REVIEW"]):
        c[2 + i].metric(s.replace("_", " ").title(), int(status[status.mapping_status == s].n.sum()))
    st.subheader("Human review queue")
    st.dataframe(q("""SELECT r.encounter_id, e.diagnosis_text, r.predicted_icd10, d.icd10_description,
                             ROUND(r.mapping_confidence, 3) confidence, r.mapping_method
                      FROM AUDIT.AI_ICD_REVIEW_QUEUE r
                      JOIN RAW.ENCOUNTERS e ON r.encounter_id = e.encounter_id
                      LEFT JOIN GOLD.DIM_DIAGNOSIS d ON r.predicted_icd10 = d.icd10_code
                      ORDER BY confidence"""), **W, hide_index=True)
    st.subheader("Sample AI-coded encounters")
    st.dataframe(q("""SELECT e.diagnosis_text, e.icd10_code, d.icd10_description, ROUND(e.mapping_confidence, 3) confidence,
                             e.mapping_method, e.mapping_status
                      FROM RAW.ENCOUNTERS e LEFT JOIN GOLD.DIM_DIAGNOSIS d ON e.icd10_code = d.icd10_code
                      WHERE e.icd10_source = 'AI' ORDER BY confidence LIMIT 50"""), **W, hide_index=True)

elif page == "Denial-risk worklist":
    st.title("Pre-submission denial-risk worklist")
    st.caption("Gradient-boosting model trained on historical claim outcomes; scores joined to the existing fact via a view.")
    payers = q("SELECT DISTINCT payer FROM GOLD.FACT_CLAIM ORDER BY 1").payer.tolist()
    c1, c2 = st.columns(2)
    band = c1.multiselect("Risk band", ["HIGH", "MEDIUM", "LOW"], default=["HIGH"])
    sel = c2.multiselect("Payer", payers, default=payers)
    if band and sel:
        bl = ",".join(f"'{b}'" for b in band)
        pl = ",".join(f"'{p}'" for p in sel)
        wl = q(f"""SELECT claim_id, payer, cpt_code, icd10_code, billed_amt, ROUND(denial_risk_score, 3) risk, risk_band,
                          is_anomaly, dq_flags
                   FROM GOLD.VW_FACT_CLAIM_AI
                   WHERE claim_status = 'PENDING' AND risk_band IN ({bl}) AND payer IN ({pl})
                   ORDER BY risk DESC""")

        def reasons(r):
            out = []
            if r.payer in ("Medicaid", "Cigna"):
                out.append("High-denial payer: verify eligibility/prior auth")
            if r.cpt_code in ("99285", "99223"):
                out.append("High-acuity CPT: attach supporting documentation")
            if r.is_anomaly:
                out.append("Unusual amount for this CPT: check charge entry")
            if isinstance(r.dq_flags, str) and r.dq_flags:
                out.append(f"DQ flags: {r.dq_flags}")
            return " | ".join(out) or "Review payer rules"

        if not wl.empty:
            wl["recommendation"] = wl.apply(reasons, axis=1)
        c = st.columns(2)
        c[0].metric("Pending claims in worklist", f"{len(wl):,}")
        c[1].metric("Billed amount at risk", money(wl.billed_amt.sum() if len(wl) else 0))
        st.dataframe(wl.drop(columns=["is_anomaly", "dq_flags"]), **W, hide_index=True)

elif page == "PHI de-identification":
    st.title("PHI de-identification")
    st.caption("Regex + known-entity masking before any AI sees clinical text. Only de-identified notes leave silver.")
    notes = q("SELECT note_id, note_deid, phi_entities FROM AI.CLINICAL_NOTES_DEID LIMIT 200")
    c = st.columns(2)
    c[0].metric("Notes de-identified", f"{len(notes):,}+")
    leak = notes.note_deid.str.contains(r"\d{3}-\d{2}-\d{4}|@", regex=True).sum()
    c[1].metric("Residual SSN/email patterns", int(leak), help="Leak check: must be 0")
    st.dataframe(notes.head(25), **W, hide_index=True)

elif page == "Ask your data":
    st.title("Ask your data (governed text-to-SQL)")
    st.caption("Known questions → verified queries; new questions → LLM (Ollama locally) with SQL guardrails.")
    try:
        from ai_agents.text_to_sql_agent import VERIFIED, generate_sql, guard, match_verified
        from healthstream.llm import LLMClient
    except Exception:
        st.warning("The agent modules (ai_agents/, healthstream/) are not deployed with this app. "
                   "Upload them next to the app file, or use the GitHub/Streamlit Cloud version.")
        st.stop()
    examples = [v[0].split("?")[0] + "?" if "?" in v[0] else v[0].split(",")[0] for v in VERIFIED]
    qtext = st.text_input("Question", value=examples[0])
    st.caption("Try: " + " · ".join(examples[1:]))
    if st.button("Ask", type="primary") and qtext:
        llm = LLMClient()
        sql, score = match_verified(qtext)
        route = "verified_query"
        if score < float(os.environ.get("VERIFIED_QUERY_THRESHOLD", "0.45")) and llm.available:
            route, sql = "llm", generate_sql(qtext, llm)
        try:
            safe_sql = guard(sql)
            df = q(safe_sql)
            st.success(f"route = {route} (verified-query similarity {score:.2f})")
            st.code(" ".join(safe_sql.split()), language="sql")
            st.dataframe(df, **W, hide_index=True)
        except Exception as e:
            st.error(f"Blocked or failed: {e}")
    if not LLMClient().available:
        st.info("No LLM configured here, so new questions use the closest verified query. "
                "Locally: set OLLAMA_MODEL to enable LLM-written SQL.")

else:
    st.title("Architecture")
    st.markdown("""
**On-prem SQL Server** → **ADF** (self-hosted IR, metadata-driven watermark loads) → **ADLS Gen2 landing**
→ **Databricks medallion** (bronze → silver → gold, PySpark) → **Snowflake** serving layer → this dashboard.

| Layer | AI added (additive only, existing model untouched) |
|---|---|
| Bronze | Schema-drift agent: auto-maps renamed columns, allows new ones, quarantines breaking changes |
| Silver | DQ rules + IsolationForest anomalies · PHI de-identification · ICD-10 mapping (kNN → LLM → human review) |
| Gold | Denial-risk model (MLflow) as a side table + view |
| Serving | Governed text-to-SQL · pipeline failure-triage agent |
| Ops | Local LLM via Ollama; circuit breaker so the pipeline never blocks on AI |
""")
    st.markdown("Code, CI and the full write-up: [github.com/rajadityahcl/healthstream-ai](https://github.com/rajadityahcl/healthstream-ai)")
