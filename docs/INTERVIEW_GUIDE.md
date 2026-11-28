# Interview Guide — AI Data Engineer (Healthcare)

## 1. Where each tool fits (one line each)
- **ADF**: *move and orchestrate*. Connectivity to on-prem (SHIR), copy, scheduling, dependencies, retries, alerts. Not for heavy transforms.
- **Databricks + PySpark**: *transform at scale*. Medallion layers, Delta (ACID, MERGE, time travel), ML/MLflow, distributed AI with pandas UDFs.
- **Snowflake**: *serve and govern*. BI concurrency, RBAC, masking, data sharing, Cortex LLMs next to the data.
- **Python**: glue + AI. UDFs, agents, ML, tests, Azure Functions.
- **SQL**: the contract language. Source extracts, MERGE/SCD2, reconciliation, Snowflake models, text-to-SQL output.

## 2. On-prem → cloud migration layers (say it as a flow)
1. **Source (on-prem SQL Server)**: OLTP tables + existing `edw.*` star schema. Change tracking via `last_updated` watermark or CDC.
2. **Connectivity**: Self-hosted Integration Runtime inside the hospital network (outbound 443 only), with ExpressRoute or VPN. Secrets in Key Vault.
3. **Extract (ADF)**: metadata-driven `ForEach` over a config file → Lookup old/new watermark → Copy delta rows → parquet in `landing/` → update watermark. One child pipeline serves N tables.
4. **Landing (ADLS)**: immutable raw files partitioned by `load_date`. Allows replay and audit.
5. **Bronze (Delta)**: source-conformed, strings, audit columns (`_load_date`, `_source_file`, `_ingest_ts`). Auto Loader with schema evolution.
6. **Silver**: typed, deduped (latest wins), DQ-checked, PHI de-identified, standardized codes (ICD-10).
7. **Gold**: the **existing** star schema rebuilt 1:1 (same names and grain). Dimensions use SCD2 via Delta `MERGE`.
8. **Serving (Snowflake)**: published via the Spark connector, or zero-copy via Iceberg. RBAC, tag-based PHI masking, BI warehouses.
9. **Validation / cut-over**: parallel run on-prem vs cloud. Reconcile row counts, sums and `HASH_AGG` per `date_key`. Repoint Power BI, then decommission.

**Migration strategies to name:** lift-and-shift (what we did for the model) → re-platform (Delta/Snowflake features) → modernize (AI). Use historical full load + incremental, a backfill plan, and rollback by keeping on-prem read-only for N weeks.

## 3. "The data model already exists — how do you introduce AI?" (the hint)
- **Never change existing column semantics or grain.** Reports depend on them.
- **Additive columns**: nullable, at the end (`anomaly_score`, `icd10_source`, `mapping_confidence`).
- **Side tables + views**: `ai.claim_denial_risk` joined in `vw_fact_claim_ai`. The base fact stays untouched.
- **Insert AI as pipeline steps** between existing layers, not as a new pipeline. Example: the DQ step sits between bronze and silver.
- **Use labels the model already has**: `claim_status` → denial model; historically coded encounters → ICD mapper training data.
- **Fallbacks**: an LLM outage → deterministic path. Low confidence → human review queue. The pipeline never blocks on AI.
- **Governance**: only de-identified text reaches LLMs. Prefer in-platform models (Cortex, Databricks Model Serving) and a BAA. Log every AI decision with confidence and method.

## 4. AI use cases in data engineering (deep list)
**Built in this project**
1. Schema-drift detection and auto-mapping (contracts + similarity + LLM)
2. Data quality: rules + unsupervised anomaly detection + LLM narrative
3. PHI/PII detection and de-identification in unstructured text
4. Code standardization / entity resolution (free text → ICD-10) with a confidence cascade and HITL
5. Predictive enrichment in gold (denial risk) with MLflow
6. LLM enrichment in the warehouse (Cortex summarize / classify / extract / embed)
7. Governed natural-language-to-SQL for business users
8. Ops agent: failure triage, root-cause classification, auto-retry vs page

**Also worth mentioning**
- LLM-generated documentation and lineage descriptions (Unity Catalog AI comments)
- SQL / pipeline code generation and migration (T-SQL stored procs → PySpark), always with tests
- Patient entity resolution / MPI matching (fuzzy plus ML) across facilities
- Vector search / RAG over clinical guidelines and payer policies
- Cost and performance agents (warehouse right-sizing, skew detection)
- Synthetic data generation for non-prod environments (no PHI in dev)

## 5. Your 60-second project story (STAR)
- **S**: Hospital EDW on SQL Server, migrating to Azure + Snowflake. The star schema and reports had to keep working.
- **T**: Migrate incrementally, then add AI to cut manual DQ work, coding backlog and claim denials. HIPAA-safe.
- **A**: Metadata-driven ADF with watermarks over a SHIR; Databricks medallion. Inserted AI at each layer: a drift agent in bronze; DQ anomaly detection, PHI masking and ICD mapping in silver; a denial-risk model in gold. Published to Snowflake with tag-based masking and Cortex summaries. Added a governed text-to-SQL agent and an ADF failure-triage agent.
- **R** (from the local run): drift auto-resolved, 132 bad rows quarantined plus 70 anomalies flagged, 92% ICD accuracy on auto-accepted codes with the rest routed to coders, denial model AUC ≈ 0.70 feeding a pre-submission worklist. Zero changes to existing report columns.

## 6. Likely questions — crisp answers
- **Why ADF *and* Databricks?** ADF handles connectivity and orchestration to on-prem; Databricks handles compute. Keeps transforms out of ADF data flows.
- **Incremental load?** A watermark on `last_updated` (or CDC for deletes) and a stored proc that updates it after success. Auto Loader checkpoints in Databricks.
- **Late or duplicate data?** Window `row_number()` by key ordered by `_ingest_ts`. In gold, `MERGE` is idempotent.
- **SCD2?** A MERGE with the union trick: changed rows are staged twice, one copy expires the old version and the other inserts the new one.
- **Why not let the LLM pick any ICD code?** Hallucination. The LLM can only choose from retrieved candidates (RAG), and low confidence goes to a human.
- **PHI and LLMs?** De-identify first. Use in-platform models (Cortex) or a BAA-covered endpoint. Never put raw notes in prompts.
- **Measuring AI quality?** Mapping accuracy per confidence band, model AUC and drift monitoring, false-positive rate on anomalies, review-queue SLA.
- **Cost control for LLMs?** Streams/Tasks process only new rows, results are cached in tables, a separate `WH_AI` warehouse has a resource monitor, and cheap tiers run first.
- **Migration validation?** Parallel run, reconciliation (counts, sums, hash per partition), and report-level diff before cut-over.
- **Schema change in source?** The drift agent auto-maps renames and allows additive columns via `mergeSchema`. Breaking changes are quarantined and alerted, and a contract update needs approval.

## 7. Talking about scale
- Replace `toPandas()` training with Spark ML or distributed sklearn on a sample. Score with `mapInPandas` and a model loaded from MLflow.
- Replace TF-IDF kNN with Databricks Vector Search or Snowflake `VECTOR` + `EMBED_TEXT`.
- Use job clusters, Photon, AQE, partitioning on `service_date`, and Z-order/liquid clustering on `patient_sk`.
