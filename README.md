# HealthStream AI — Injecting AI into an Existing Healthcare Data Platform

**Scenario:** A hospital network is migrating its on-prem SQL Server EDW (claims, encounters, clinical notes) to Azure + Snowflake.
The star schema **already exists** and Power BI / finance depend on it.
The goal is to migrate it **without breaking anything**, then add AI **into the existing pipelines**.

Stack: **ADF · ADLS Gen2 · Databricks (PySpark, Delta, MLflow) · Snowflake (Cortex) · Python · SQL**
Data: 100% synthetic healthcare data (patients, providers, encounters, claims, clinical notes). No real PHI.

---

## Architecture

```mermaid
flowchart LR
  subgraph ONPREM[On-prem hospital DC]
    SQL[(SQL Server HospitalEDW<br/>dbo.* + edw.* star schema)]
  end
  subgraph AZ[Azure]
    SHIR[Self-hosted IR] --> ADF[ADF<br/>metadata-driven<br/>watermark copy]
    ADF --> L[(ADLS landing<br/>parquet)]
    L --> B[(Bronze<br/>Delta, raw + audit cols)]
    B --> S[(Silver<br/>typed, deduped,<br/>de-identified)]
    S --> G[(Gold<br/>existing star schema<br/>+ additive AI cols)]
    AI1{{AI: schema-drift agent}} -.-> B
    AI2{{AI: DQ rules + IsolationForest + LLM summary}} -.-> S
    AI3{{AI: PHI de-identification}} -.-> S
    AI4{{AI: ICD-10 mapper kNN→LLM→HITL}} -.-> S
    AI5{{ML: denial-risk model MLflow}} -.-> G
    KV[Key Vault] -.-> ADF
    FN{{AI: failure-triage agent<br/>Azure Function}}
    ADF -- on failure --> FN
  end
  subgraph SF[Snowflake]
    SG[(GOLD + AI + AUDIT)]
    CX{{Cortex: SUMMARIZE / CLASSIFY /<br/>EMBED + VECTOR / COMPLETE}}
    T2S{{Text-to-SQL agent /<br/>Cortex Analyst}}
    SG --- CX
    SG --- T2S
  end
  SQL --> SHIR
  G --> SG
  SG --> BI[Power BI / revenue-cycle worklists]
```

## Where each tool is used

| Tool | Role in this project | Files |
|---|---|---|
| **SQL Server (on-prem)** | Existing source + existing star schema, watermark table, CDC option | `onprem_source/` |
| **ADF** | Extract & orchestrate: SHIR → metadata-driven ForEach → incremental copy → Databricks notebooks → failure webhook | `adf/`, `config/ingestion_metadata.json` |
| **ADLS Gen2** | Landing + medallion storage (`landing/bronze/silver/gold`) | `healthstream/env.py` |
| **Databricks + PySpark** | Transform: Auto Loader, dedupe, DQ, PHI masking (pandas UDF), ICD mapping, SCD2 MERGE, ML | `databricks/notebooks/` |
| **Python** | AI modules, agents, data generator, tests | `healthstream/`, `ai_agents/` |
| **Snowflake** | Serving layer: RBAC, tag-based PHI masking, Cortex AI, Streams/Tasks, DMFs, Cortex Analyst | `snowflake/` |
| **SQL** | Everywhere: T-SQL source, Spark SQL MERGE, Snowflake DDL/Cortex | all of the above |

## AI use cases inserted into the existing pipeline

| # | Where | What | Result (local run) |
|---|---|---|---|
| 1 | Bronze | **Schema-drift agent**: auto-maps renamed columns, allows additive columns, quarantines breaking ones | `billed_amount → billed_amt` auto-mapped; `telehealth_flag` added |
| 2 | Silver | **AI data quality**: rules + IsolationForest per CPT (`applyInPandas`) + LLM steward summary | 132 rows quarantined, 70 billing anomalies flagged |
| 3 | Silver | **PHI de-identification** of notes (regex + known entities + optional NER), salted tokens | Leak check passes (0 SSN/email left) |
| 4 | Silver | **ICD-10 mapping** of free-text diagnoses: kNN on historical coded data → LLM re-rank → human review | 92% accurate on auto-accepted; 59 rows sent to coder review |
| 5 | Gold | **Claim denial-risk model** trained on existing `claim_status` labels; side table + view | AUC ≈ 0.70; HIGH band → worklist |
| 6 | Snowflake | **Cortex**: note summaries, follow-up classification, embedding-based ICD suggestions, LLM claim fix tips | `snowflake/03_*.sql` |
| 7 | Serving | **Governed text-to-SQL agent** (SELECT-only, allow-list, auto-LIMIT, self-correct) | `ai_agents/text_to_sql_agent.py` |
| 8 | Ops | **Pipeline failure-triage agent** (rules → LLM) called by ADF on failure | `ai_agents/pipeline_triage_agent.py` |

**Design rule:** AI is **additive**. Same table names, columns and grain as on-prem. New nullable columns go at the end; new `ai_*` side tables are joined through views. If the LLM is unavailable, every step falls back to deterministic logic. An LLM outage never fails the pipeline.

## Run it locally (no cloud account needed)

```bash
pip install -r requirements.txt        # needs Java 17+ for PySpark
python local_runner/run_all.py         # ~40s: generate → bronze → silver → gold → ML → "Snowflake" (DuckDB) → agents
python -m pytest -q tests              # 9 tests
python ai_agents/text_to_sql_agent.py "denial rate by payer"
```
Optional: `export ANTHROPIC_API_KEY=...` (or the Azure OpenAI vars) to turn on the LLM tiers: drift reasoning, ICD re-rank, DQ narrative, triage, text-to-SQL.

## Deploy to Azure / Snowflake
➡️ **Step-by-step free-tier guide: [docs/DEPLOYMENT_GUIDE.md](docs/DEPLOYMENT_GUIDE.md)** (Azure for Students + Azure SQL free offer + Databricks Free Edition + Snowflake trial).

Production outline:
1. Create the source schema in SQL Server: `onprem_source/sqlserver_existing_edw.sql`. Install the SHIR on a VM in the hospital network.
2. Create ADLS containers `landing, bronze, silver, gold, audit, quarantine, config`. Upload `config/ingestion_metadata.json` to `config/`.
3. ADF: Git-integrate the repo and publish `adf/` (linked services → datasets → pipelines → trigger).
4. Databricks: Repos → this repo, a Unity Catalog catalog `healthstream` with schemas per layer, and a Key Vault-backed secret scope `kv-healthstream`.
5. Snowflake: run `snowflake/01 → 04`. Upload `semantic_model.yaml` for Cortex Analyst.
6. Azure Function: wrap `pipeline_triage_agent.main` and point the ADF `AI_Failure_Triage` URL at it.

## Repo map
```
adf/                  production ADF: SQL Server via SHIR -> ADLS -> Azure Databricks notebooks -> triage webhook
adf_free/             free-tier ADF: Azure SQL free offer -> ADLS (ingestion only)
config/               metadata-driven ingestion config
onprem_source/        existing SQL Server EDW DDL + watermark proc + load_to_sql.py (loads synthetic data, simulates day-2 drift)
databricks/notebooks/ 00 setup, 01 bronze → 07 publish (run on Databricks Free Edition, Azure Databricks, or locally)
databricks/job_healthstream.json  Databricks Job (serverless) definition
healthstream/         env abstraction, LLM client, AI modules (phi, dq, drift, icd mapper)
ai_agents/            text-to-SQL agent, pipeline triage agent
snowflake/            security, existing model, Cortex AI, streams/tasks/DMFs, semantic model, load_to_snowflake.py
azure_function/       triage agent as an Azure Function
.github/workflows/    CI: tests + end-to-end run + JSON validation
data_generator/       synthetic EHR with injected DQ issues, PHI leaks, messy dx text, schema drift
local_runner/         one-command end-to-end demo
tests/                unit tests for the AI components
docs/INTERVIEW_GUIDE.md     how to explain all of this
docs/DEPLOYMENT_GUIDE.md    free-tier deploy & test, step by step
```
