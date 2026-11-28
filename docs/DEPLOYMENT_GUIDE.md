# HealthStream AI: Deploy & Test Guide (Free Tiers)

## 0. The plan at a glance

| Layer | Free option (recommended) | Cost | Limits that matter |
|---|---|---|---|
| Source DB ("on-prem") | **Azure SQL Database free offer** *or* **SQL Server Developer** on your laptop | $0 | Azure SQL: 100k vCore-sec/month, 32 GB, auto-pauses when exhausted |
| Ingestion | **Azure Data Factory** on **Azure for Students** | ~$0–1 from the $100 credit | 5 low-frequency activities always free; the rest is cents per run |
| Lake | **ADLS Gen2** (Storage account, LRS) | cents | — |
| Transform + ML | **Databricks Free Edition** | $0 forever | Serverless only; outbound internet limited to trusted domains; can't be an ADF linked service |
| Warehouse + LLMs | **Snowflake 30-day trial** (Enterprise, AWS) | $0 ($400 credit) | 30 days; trial blocks some external network access |
| CI | **GitHub Actions** (public repo) | $0 | — |
| Triage agent | **Azure Functions** consumption plan | $0 (monthly free grant) | Optional |
| Full Azure-native orchestration | Azure Databricks **14-day Trial (Premium)** | VM cost from the credit | Optional; only to demo ADF → Databricks activities |

**Two ways to connect the pieces:**
- **Free path (do this):** ADF loads Azure SQL → ADLS. A Databricks Free Edition Job runs the medallion and AI steps. Gold is loaded into Snowflake.
- **Azure-native path (optional, Phase 8):** ADF `pl_master_healthstream` calls Azure Databricks notebooks directly. This is the production design described in the README.

---

## Phase 1 · Local run (30 min)
1. Install Python 3.11+, Java 17 (Temurin) and Git.
2. Unzip the project and set it up:
   ```bash
   cd healthstream-ai
   python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
   pip install -r requirements.txt
   ```
3. Run it:
   ```bash
   python local_runner/run_all.py      # ~40 s
   python -m pytest -q tests           # expect: 9 passed
   ```
4. ✅ What you should see:
   - `[drift] auto-mapped 'billed_amount' -> 'billed_amt'`
   - `PHI leak check passed`
   - ICD accuracy ~78% overall (~92% on AUTO_ACCEPTED)
   - Denial AUC ~0.70
   - Text-to-SQL answers printed
5. Optional, to turn on the LLM tiers: `export ANTHROPIC_API_KEY=...` and re-run. The output then shows `method: llm` and LLM-written summaries.

## Phase 2 · GitHub + CI (15 min)
1. Create a public repo, e.g. `rajadityahcl/healthstream-ai`.
2. Push the code:
   ```bash
   git init && git add . && git commit -m "HealthStream AI" && git branch -M main
   git remote add origin https://github.com/rajadityahcl/healthstream-ai.git && git push -u origin main
   ```
3. ✅ The **Actions** tab shows `ci` green. It runs the tests, the end-to-end pipeline and JSON validation.
4. Never commit `.env`, keys or passwords. `.gitignore` already excludes the generated data.

## Phase 3 · Accounts (20 min)
1. **Azure for Students**: sign up with your UConn email (no credit card).
2. Right away, set a guardrail: Portal → **Cost Management → Budgets → $5 budget** with an email alert.
3. Create one resource group, `rg-healthstream`, in **East US**. Put everything in it so cleanup is a single delete.
4. **Databricks Free Edition**: sign up at databricks.com (Free Edition, not the trial). Optional: *Verify with LinkedIn* to unlock outbound internet.
5. **Snowflake trial**:
   - Pick **Enterprise** edition: tags, masking policies and Data Metric Functions need it.
   - Pick **AWS, US East or US West**: the widest choice of Cortex models.

## Phase 4 · Source database (30 min) — pick one

### Option A: Azure SQL Database free offer (any OS)
1. Portal → **SQL databases → Create** → click **Apply offer** (free banner).
2. Fill in:
   - Database: `HospitalEDW`
   - New server: SQL auth, admin `sqladmin`
   - When the free limit is reached: **Auto-pause until next month**, so you're never billed
3. Server → **Networking** → add your client IP and tick **Allow Azure services**, so ADF can connect.
4. Load the data from your laptop (needs [ODBC Driver 18](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server)):
   ```bash
   pip install sqlalchemy pyodbc
   python data_generator/generate_synthetic_ehr.py --out landing
   python onprem_source/load_to_sql.py --server <srv>.database.windows.net --user sqladmin --password '<pwd>'
   ```
5. ✅ In Query editor, `SELECT COUNT(*) FROM dbo.claims` returns ~6k and `SELECT * FROM etl.watermark` shows 4 rows at 1900-01-01.

### Option B: true hybrid — SQL Server on your laptop + Self-hosted IR (Windows only; best interview story)
1. Install **SQL Server 2022 Developer** (free) and **SSMS**. Enable SQL auth and TCP/IP.
2. Create database `HospitalEDW`.
3. Run `onprem_source/load_to_sql.py --server localhost --user sa --password '<pwd>' --trust-cert`.
4. In ADF (Phase 5): **Manage → Integration runtimes → New → Self-hosted**. Name it `shir-hospital-dc`, download the installer, and register it with the key it gives you.
5. Use the `adf/` folder (SQL Server + SHIR) instead of `adf_free/` in Phase 5.

## Phase 5 · ADLS + ADF ingestion (45 min)
1. **Storage account**:
   - Name: `healthstreamlake<initials>` (must be globally unique)
   - Standard, **LRS**
   - **Enable hierarchical namespace** (this is what makes it ADLS Gen2)
2. Create containers `landing` and `config`. Upload `config/ingestion_metadata.json` to `config`.
3. **Data Factory**: create `adf-healthstream-<initials>` in the same resource group.
4. Storage account → **Access control (IAM)** → add role **Storage Blob Data Contributor** → assign it to the ADF **managed identity**.
5. Get the pipelines into ADF:
   - ADF Studio → **Manage → Git configuration** → GitHub → your repo, branch `main`, **root folder `/adf_free`** (or `/adf` for Option B).
   - Without Git: create each object in the Studio via **{} code view** and paste the JSON.
6. Edit placeholders:
   - `ls_adls_gen2` URL → `https://<your-account>.dfs.core.windows.net`
   - `ls_source_azuresql` server/user → yours, and type the password in the Studio
7. **Test connection** on both linked services, then **Publish**.
8. Run `pl_master_free` with **Debug** (or **Trigger now**).
9. ✅ Checks:
   - Monitor tab: 6 green `pl_copy_table_incremental_free` runs
   - Storage: `landing/hospital_edw/<entity>/load_date=YYYY-MM-DD/*.parquet`
   - SQL: `etl.watermark` dates updated
10. **Incremental test:** trigger again. Claims copy should read **0 rows**, because the watermark works.
11. **Schema-drift test:**
    ```bash
    python onprem_source/load_to_sql.py --server ... --simulate-day2
    ```
    Trigger again. Only the ~600 new claims are copied, with `billed_amount` and `telehealth_flag`.
12. Optional: enable trigger `tr_daily_free`. Disable it when you're done.

## Phase 6 · Databricks Free Edition (45 min)
1. Workspace → **Workspace → Create → Git folder** → your GitHub repo URL.
2. Open `databricks/notebooks/00_setup_free_edition` and run it on serverless compute.
   - It creates schemas `workspace.{landing,bronze,silver,gold,audit,quarantine}` and a volume `workspace.landing.files`.
   - With `generate_sample_data = yes` it also generates the synthetic data in the volume (quick start).
3. **Use your real ADF output instead** (better story): set `generate_sample_data = no` and copy the ADLS files into the volume.
   - Download `landing/hospital_edw/` with **Azure Storage Explorer** (free).
   - Upload with the Databricks CLI:
     ```bash
     databricks auth login --host https://<your-free-workspace-url>
     databricks fs cp -r ./hospital_edw dbfs:/Volumes/workspace/landing/files/hospital_edw
     ```
4. Run notebooks `01` → `07` in order (interactive first, so you see the output).
5. If a cell says `ModuleNotFoundError: sklearn`, add a first cell `%pip install scikit-learn` (or add it under the notebook's **Environment** panel).
6. ✅ Checks in Databricks:
   - `01` prints the drift auto-map. `SELECT * FROM workspace.audit.schema_drift_log`
   - `02`: `SELECT rule, severity, count(*) FROM workspace.audit.dq_issue_log GROUP BY ALL`
   - `03` prints `PHI leak check passed`
   - `04`: `SELECT * FROM workspace.audit.ai_icd_review_queue` (the human-review queue)
   - `05`: `DESCRIBE workspace.gold.fact_claim` shows the original columns **plus** the AI columns at the end
   - `06`: **Experiments** shows the MLflow run with `auc`. **Catalog → Models** shows `workspace.gold.claim_denial_risk`
   - `07`: on Free Edition the direct Snowflake write usually can't get out, so it **exports parquet** to `/Volumes/workspace/landing/files/export/` (expected)
7. **SCD2 test:**
   ```sql
   UPDATE workspace.silver.patients SET payer = 'Aetna' WHERE patient_id = 'P100000';
   ```
   Re-run `05`, then:
   ```sql
   SELECT * FROM workspace.gold.dim_patient WHERE patient_id = 'P100000';
   ```
   ✅ 2 rows: the old one with `is_current = false`, the new one current.
8. **Orchestrate**:
   - **Jobs & Pipelines → Create job → ⋮ → Edit as JSON** → paste `databricks/job_healthstream.json`
   - Set `git_url` to your repo and `on_failure` to your email
   - **Run now**. ✅ All 8 tasks green in the DAG view
9. Download the export:
   ```bash
   databricks fs cp -r dbfs:/Volumes/workspace/landing/files/export ./export
   ```

## Phase 7 · Snowflake (45 min)
1. In Snowsight → **Projects → Worksheets**, run `snowflake/01_setup_security.sql`, then `02_existing_gold_model.sql`.
   Then `GRANT ROLE ROLE_ANALYST TO USER <you>;` so you can test masking later.
2. Make a key pair for your user (password-only logins for tools are being phased out):
   ```bash
   openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
   openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
   ```
   In Snowsight:
   ```sql
   ALTER USER <you> SET RSA_PUBLIC_KEY = '<contents of rsa_key.pub without the header/footer lines>';
   ```
3. Load the data:
   ```bash
   pip install "snowflake-connector-python[pandas]"
   export SNOWFLAKE_ACCOUNT=<org>-<account> SNOWFLAKE_USER=<you> SNOWFLAKE_PRIVATE_KEY_FILE=rsa_key.p8
   python snowflake/load_to_snowflake.py --source export        # or --source lakehouse (local run output)
   ```
4. Run `03_ai_extensions_cortex.sql`, then `04_streams_tasks_dq.sql`.
5. If Cortex says a model isn't available in your region:
   ```sql
   ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION = 'ANY_REGION';
   ```
   Or swap in another model name.
6. ✅ Checks:
   - `SELECT * FROM AI.NOTE_INSIGHTS LIMIT 10;` → summaries + follow-up class
   - `SELECT * FROM AI.ICD_REVIEW_SUGGESTIONS;` → top-3 embedding suggestions per review-queue row
   - `SELECT * FROM AI.VW_HIGH_RISK_CLAIM_WORKLIST LIMIT 5;` → LLM fix recommendations
   - `USE ROLE ROLE_ANALYST; SELECT PATIENT_ID FROM GOLD.DIM_PATIENT LIMIT 5;` → `***MASKED***` (script `03` tags the column)
   - `SELECT * FROM AUDIT.VW_RECON_FACT_CLAIM;` → migration reconciliation by date
   - `SHOW TASKS;` → `TSK_SUMMARISE_NEW_NOTES` started
7. **Cortex Analyst** (optional):
   ```sql
   CREATE STAGE AI.SEMANTIC_MODELS;
   ```
   Upload `semantic_model.yaml` to that stage (Snowsight → Data → stage → **+ Files**). Then **AI & ML → Cortex Analyst** → pick the file and ask "denial rate by payer".
8. **Cost guardrails**: keep `AUTO_SUSPEND = 60`, uncomment the resource monitor in `04`, and suspend the task when you're done:
   ```sql
   ALTER TASK AI.TSK_SUMMARISE_NEW_NOTES SUSPEND;
   ```

## Phase 8 · Agents (30 min)
1. **Text-to-SQL** (local, against the DuckDB stand-in):
   ```bash
   python ai_agents/text_to_sql_agent.py "billing anomalies by CPT code"
   ```
   ✅ SQL + result. Then try `"delete all claims"` and confirm it's **blocked by the guard**.
2. **Triage agent as an Azure Function** (optional, free grant):
   ```bash
   cp -r ai_agents healthstream azure_function/
   cd azure_function && func start      # Azure Functions Core Tools
   curl -X POST "localhost:7071/api/triage" -H "Content-Type: application/json" -d '{"pipeline":"pl_master_free","run_id":"1"}'
   ```
   ✅ The JSON shows `category: SHIR_OFFLINE`, `action: PAGE_ONCALL`.
3. Deploy it to Azure:
   - Create a Function App (Python, **Consumption/Flex**) in `rg-healthstream`
   - `func azure functionapp publish <app-name>`
   - Point a Web activity in ADF at `https://<app>.azurewebsites.net/api/triage?code=<function-key>`, wired to the **Failed** dependency
4. **Failure test**: change the SQL password in `ls_source_azuresql` to a wrong one and trigger. ✅ ADF fails → the Function returns `AUTH_SECRET`.

## Phase 9 · Optional: full Azure-native orchestration (uses student credit)
- Create an **Azure Databricks** workspace with pricing tier **Trial (Premium – 14 days free DBUs)**.
  - You still pay for the VMs from your credit: use a **single-node, smallest VM**, with auto-terminate after 10 min.
  - Student subscriptions have low vCPU quotas. A 4-core single node fits.
- Set the cluster env var `HS_CATALOG=workspace` (or create a `healthstream` catalog). Link the repo as a Git folder.
- Publish `adf/` with linked service `ls_databricks` (MSI or PAT, cluster id) and run `pl_master_healthstream`.
  - ✅ ADF Monitor shows **Copy → NB_01 … NB_07** as one chain, and `AI_Failure_Triage` runs only on failure.
- **Delete the workspace when done.** Its managed resource group holds VMs/disks that keep costing money.

---

## Test checklist (screenshot each for your portfolio)

| # | Test | Where | Expected |
|---|---|---|---|
| 1 | Unit + e2e CI | GitHub Actions | green |
| 2 | Full + incremental load | ADF Monitor | 2nd run copies 0 rows |
| 3 | Schema drift | `audit.schema_drift_log` | `DRIFT_AUTO_RESOLVED`, rename mapped |
| 4 | DQ quarantine + anomalies | `audit.dq_issue_log` | BLOCKING + REVIEW rows |
| 5 | PHI removal | notebook 03 | leak check passed |
| 6 | ICD AI + HITL | `audit.ai_icd_review_queue` | low-confidence rows only |
| 7 | Existing model intact | `DESCRIBE gold.fact_claim` | original columns unchanged, AI cols appended |
| 8 | SCD2 | `gold.dim_patient` | 2 versions after a payer change |
| 9 | ML tracking | MLflow / UC Models | run + registered model |
| 10 | Snowflake masking | `ROLE_ANALYST` | `***MASKED***` |
| 11 | Cortex AI | `AI.NOTE_INSIGHTS`, worklist view | summaries, recommendations |
| 12 | Text-to-SQL guardrails | agent | DML blocked |
| 13 | Failure triage | Function + ADF | correct category/action |

## Cleanup (avoid surprise charges)
- Azure: **delete resource group `rg-healthstream`**. That removes SQL, storage, ADF and Functions together. Also delete any Azure Databricks workspace.
- Snowflake:
  ```sql
  ALTER TASK AI.TSK_SUMMARISE_NEW_NOTES SUSPEND;
  ALTER WAREHOUSE WH_AI SUSPEND;
  ```
  The trial ends on its own; no card is on file.
- Databricks Free Edition: nothing to clean. Pause or delete the job schedule.

## Troubleshooting
- **ADF "Login failed" against Azure SQL**: the server firewall needs **Allow Azure services** turned on.
- **ADF 403 on ADLS**: the role assignment for the ADF managed identity is missing or still propagating. Wait 5 min.
- **SHIR shows offline**: start the *Microsoft Integration Runtime* service on your laptop. The agent classifies this as `SHIR_OFFLINE`.
- **Databricks `No landed files found`**: run `00` with `generate_sample_data = yes`, or check the upload path under `/Volumes/workspace/landing/files/`.
- **Free Edition daily quota hit**: compute pauses until the next day. Use `--patients 500` for smaller data.
- **`write_pandas` permission error**: run as `SYSADMIN`, or grant `ROLE_ETL` to your user and set `SNOWFLAKE_ROLE=ROLE_ETL`.
- **Cortex function not found or model unavailable**: check edition/region and enable cross-region inference (Phase 7, step 5).
