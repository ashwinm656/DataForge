# DATAFORGE — Enterprise Data Simulation & Intelligence Platform

DATAFORGE generates its own interconnected synthetic enterprise (suppliers → products → customers → orders → shipments → payments → incidents), streams it through **Kafka**, processes it with **pandas or Apache Spark** into a **Bronze/Silver/Gold Parquet lakehouse**, models it in a **PostgreSQL star schema**, analyses it with **SciPy/statsmodels** (hypothesis tests, A/B testing), trains and compares **scikit-learn / XGBoost / statsmodels** models tracked in **MLflow**, orchestrates everything with **Airflow**, and explains it through a **tool-using AI analyst** grounded in the data.

Every layer runs on real generated data — no mocked metrics.

| | |
|---|---|
| **Backend** | Python 3.12, FastAPI, Uvicorn, Pydantic v2, MongoDB (Motor) |
| **Frontend** | React 19, TypeScript, Vite, Tailwind CSS 4, shadcn/ui, TanStack Query, Recharts |
| **Data engineering** | Apache Kafka / Azure Event Hubs (aiokafka), Apache Spark (PySpark, Spark SQL), pandas, NumPy, Parquet (pyarrow), PostgreSQL |
| **Data science / ML** | SciPy, statsmodels, scikit-learn, XGBoost, MLflow (tracking + registry) |
| **Orchestration** | Apache Airflow 3 (retries, quality gates, drift-triggered retraining) |
| **Infra** | Docker, Docker Compose, GitHub Actions, Terraform (Azure), Databricks bundle, Azure ML job |
| **Tests** | Pytest (unit + integration: Spark, Postgres, Kafka), Airflow DAG import check, Playwright workspace |

---

## 1. Architecture

```mermaid
flowchart LR
  subgraph Generate
    G[Synthetic Data Factory<br/>deterministic seeds · 6 scenarios]
  end
  subgraph Stream
    K[(Kafka / Event Hubs<br/>topic per entity)]
    M[(Mongo capped stream<br/>lite mode)]
  end
  subgraph Lakehouse["Parquet lakehouse (local or ADLS Gen2)"]
    B[Bronze<br/>raw events]
    S[Silver<br/>cleaned · validated · quarantined]
    Gd[Gold<br/>daily KPIs · Customer-360 · suppliers]
    F[Features<br/>point-in-time]
  end
  subgraph Engines
    P[pandas engine]
    SP[Spark engine<br/>Spark SQL]
  end
  G --> K & M --> BR[(Mongo bronze_events<br/>hot landing)]
  BR --> B
  B --> P & SP --> S --> Gd
  S --> F
  S --> W[(PostgreSQL<br/>star schema)]
  Gd & S --> SRV[(Mongo serving<br/>silver_* / gold_*)]
  F --> ML[sklearn · XGBoost · statsmodels]
  ML --> MF[(MLflow tracking<br/>+ registry)]
  SRV --> API[FastAPI]
  W --> API
  MF --> API
  API --> UI[React UI]
  API --> AI[AI analyst<br/>tool-using agent]
  AF[Airflow DAGs] -->|service token| API
```

**Why each store exists (no duplicated purpose):**

- **MongoDB** — operational/serving store for the app (configs, runs, Silver/Gold serving tables, agents, audit).
- **Parquet lake** — analytical storage: what Spark, the warehouse loader, features, Databricks and Azure ML read.
- **PostgreSQL** — optional dimensional warehouse for relational SQL reporting (cohorts, margins, RFM), loaded one way from the lake.

```mermaid
sequenceDiagram
  participant F as Factory
  participant K as Kafka
  participant C as Consumer (backend)
  participant B as Bronze
  participant E as Engine (pandas|Spark)
  participant A as Airflow
  F->>K: produce (acks=all, key=entity id)
  C->>K: poll batch
  C->>B: land (unique event_id ⇒ idempotent)
  C->>K: commit offsets (only after landing)
  A->>E: POST /pipelines/run (hourly, retries)
  E->>E: Silver rules + quarantine, Gold in Spark SQL
  A->>A: quality gate ≥ 0.95, else fail → retry/alert
  A->>E: POST /features/build, /warehouse/load
```

More detail: [`docs/AUDIT_AND_PLAN.md`](docs/AUDIT_AND_PLAN.md) (repository audit, gaps found, one stated purpose per technology).

### Modes (switch with environment variables)

| | lite (default) | full (Docker Compose) | Azure |
|---|---|---|---|
| Stream `DATAFORGE_STREAM_BACKEND` | `mongo` | `kafka` | `kafka` → Event Hubs |
| Engine `DATAFORGE_PROCESSING_ENGINE` | `pandas` | `spark` | `spark` (+ Databricks jobs) |
| Lake `DATAFORGE_LAKE_URI` | `./data/lake` | Docker volume | `abfss://lake@…` (ADLS Gen2) |
| Warehouse `DATAFORGE_WAREHOUSE_URL` | off | Postgres container | PostgreSQL Flexible Server |
| MLflow `MLFLOW_TRACKING_URI` | sqlite file | MLflow server | Azure ML workspace |
| Orchestration | in-process scheduler | + Airflow | + Airflow container |

The pandas and Spark engines implement the **same rules** and are tested to produce **identical** Silver and Gold output (`tests/test_engines_and_warehouse.py`).

---

## 2. Quick start on Windows (recommended: Docker Desktop)

**Prerequisites:** Windows 10/11, [Docker Desktop](https://www.docker.com/products/docker-desktop/) with the WSL 2 backend, [Git for Windows](https://git-scm.com/download/win). For the full stack give Docker ≥ 8 GB RAM (Docker Desktop → Settings → Resources, or a `%UserProfile%\.wslconfig` with `memory=8GB`).

Sign-in uses **Clerk**: create a free application at <https://dashboard.clerk.com> (Email + password) and copy its **Publishable key** and **Secret key**.

Open **PowerShell**:

```powershell
git clone https://github.com/ashwinm656/dataforge-lab.git
cd dataforge-lab
Copy-Item .env.example .env
notepad .env        # paste CLERK_PUBLISHABLE_KEY, CLERK_SECRET_KEY; set DATAFORGE_SERVICE_TOKEN
# generate a token:  python -c "import secrets;print(secrets.token_hex(24))"
```

**Lite stack** (MongoDB + backend + frontend):

```powershell
docker compose up --build -d
docker compose exec backend python seed.py --with-ml    # ~3-6 min: 50k orders → pipeline → features → MLflow models
```

**Full stack** (adds Kafka, Spark engine, PostgreSQL warehouse, MLflow server, Airflow, Kafka UI):

```powershell
docker compose -f docker-compose.yml -f docker-compose.full.yml up --build -d
docker compose -f docker-compose.yml -f docker-compose.full.yml exec backend python seed.py --with-ml
```

| Open | URL |
|---|---|
| DATAFORGE app | <http://localhost:3000> (sign up, then **Platform · DS · MLOps · AI** in the sidebar) |
| API docs (Swagger) | <http://localhost:8001/docs> |
| MLflow UI (full) | <http://localhost:5000> |
| Airflow UI (full) | <http://localhost:8081> — enable `dataforge_medallion_hourly`, `dataforge_ml_nightly`; trigger `dataforge_historical_backfill` with parameters |
| Kafka UI (full) | <http://localhost:8080> |

Stop: `docker compose down` (add `-v` to delete data).

### Without Docker (Windows, native)

Install **Python 3.12**, **Node.js 22**, **MongoDB Community 7** (runs as a Windows service), and — only for the Spark engine — **Java 17** (e.g. Microsoft Build of OpenJDK) plus `winutils` (see Troubleshooting).

```powershell
# backend
cd backend
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item ..\.env.example .env ; notepad .env     # MONGO_URL=mongodb://localhost:27017 + Clerk keys
python seed.py --with-ml
uvicorn server:app --host 0.0.0.0 --port 8001 --reload

# frontend (second terminal)
cd frontend
corepack enable
yarn install
yarn dev        # http://localhost:3000 (proxies /api → :8001)
```

### macOS / Linux

Same as above with `python3 -m venv .venv && source .venv/bin/activate` and `cp .env.example .env`.

---

## 3. Using the platform

1. **Synthetic Factory** — pick a scenario (baseline, demand_surge, supply_disruption, economic_downturn, high_growth, quality_degradation), volumes and seed; run historical, scheduled or continuous generation.
2. **Medallion Pipelines** — runs, quality checks, quarantine, stream lag (Kafka offsets in full mode).
3. **Platform · DS · MLOps · AI** (new page):
   - *Technology stack* — health of Mongo, stream, Spark, lake, warehouse, MLflow, LLM.
   - *Lakehouse & SQL* — every Parquet table; load the warehouse; 7 named SQL reports or your own read-only query.
   - *Data Science Studio* — FDR-corrected hypothesis battery; A/B tests (randomised hash split analysed per customer, or observational splits) with CIs, power and SRM check.
   - *MLOps & MLflow* — compare candidates per task, champion registered as `dataforge-<task>@champion`, promoted only if it beats the baseline; live performance + KS/PSI drift monitoring.
   - *AI Analyst* — ask questions; see the tool trace, citations and the grounding check.
4. **XAI Investigations / DataOps / Governance** — existing explainable anomaly investigations, approval-gated agents and fault injection (inject a `dirty_batch` and watch quarantine + recovery).

---

## 4. Configuration reference

All variables are documented in [`.env.example`](.env.example). The important ones:

| Variable | Purpose |
|---|---|
| `MONGO_URL`, `DB_NAME` | Operational store |
| `CLERK_PUBLISHABLE_KEY`, `CLERK_SECRET_KEY` | User sign-in |
| `DATAFORGE_SERVICE_TOKEN` | Bearer token for Airflow/CI (≥ 24 chars) |
| `DATAFORGE_STREAM_BACKEND` = `mongo`\|`kafka`, `KAFKA_*` | Stream transport (Event Hubs: `SASL_SSL`/`PLAIN`/`$ConnectionString`) |
| `DATAFORGE_PROCESSING_ENGINE` = `pandas`\|`spark`, `SPARK_*` | Medallion engine |
| `DATAFORGE_LAKE_URI`, `AZURE_STORAGE_*` | Parquet lake location |
| `DATAFORGE_WAREHOUSE_URL` | PostgreSQL warehouse (optional) |
| `MLFLOW_TRACKING_URI`, `MLFLOW_ARTIFACT_ROOT`, `MLFLOW_UI_URL` | Experiment tracking + registry |
| `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` | Optional: any OpenAI-compatible LLM for the AI analyst and narratives. Without it, the built-in deterministic mode is used |
| `DATAFORGE_QUALITY_GATE` | Airflow quality gate threshold (default 0.95) |

---

## 5. API additions

All under `/api`, Clerk session or service token required (except `/api/health`). Full list in Swagger.

| Endpoint | |
|---|---|
| `GET /platform/stack` | component health + active configuration |
| `GET /lake/tables`, `GET /lake/preview/{layer}/{table}` | lakehouse catalog |
| `POST /features/build`, `GET /features` | feature store |
| `GET /warehouse/status`, `POST /warehouse/load`, `GET /warehouse/reports[/{name}]`, `POST /warehouse/query` | SQL warehouse |
| `GET /ds/eda`, `POST /ds/tests`, `POST /ds/ab` | data science |
| `POST /mlops/experiments`, `GET /mlops/registry`, `POST /mlops/monitor` | MLOps |
| `POST /ai/ask`, `GET /ai/tools`, `GET /ai/sessions` | AI analyst |

---

## 6. Tests

```bash
cd backend
pip install -r requirements.txt
python -m pytest -q          # 2 xdist workers; in-memory Mongo; Spark tests need Java 17+
# optional real-service lanes:
DATAFORGE_TEST_WAREHOUSE_URL=postgresql://dataforge:dataforge@localhost:5432/dataforge  \
DATAFORGE_TEST_KAFKA_BOOTSTRAP=localhost:29092  python -m pytest -q
```

PowerShell: `$env:DATAFORGE_TEST_WAREHOUSE_URL="postgresql://dataforge:dataforge@localhost:5432/dataforge"; python -m pytest -q`

| Suite | Covers |
|---|---|
| `test_settings_lake.py` | settings, service-token auth, Parquet round-trips, bronze partitions, catalog |
| `test_kafka_stream.py` | serialization, commit-after-landing, idempotent replay, poison messages, lag; real-broker round trip; Spark stream transform |
| `test_engines_and_warehouse.py` | **pandas ≡ Spark** parity on corrupted incremental data; star schema; SQL guard; Postgres load + all reports |
| `test_analytics_ml_ai.py` | point-in-time features, EDA, FDR battery, A/B (effect detection, SRM, A/A), MLflow experiments/registry/promotion, monitoring, forecast backtests, AI agent grounding (deterministic + LLM loop), API + auth |

CI (`.github/workflows/ci.yml`) runs all of it against real PostgreSQL and Kafka service containers, plus frontend typecheck/lint/build, Airflow DAG import, `terraform validate` and image builds.

---

## 7. Deploy

### Free option A — public link from your PC (Cloudflare Tunnel, 5 minutes)
With the app running locally (`docker compose up -d`):
```powershell
winget install --id Cloudflare.cloudflared
cloudflared tunnel --url http://localhost:3000
```
Open the printed `https://….trycloudflare.com` link. It works while that window and your PC stay on.

### Free option B — permanent server (Oracle Cloud Always Free)
1. Create an **Ubuntu 24.04** instance, shape **VM.Standard.A1.Flex** (4 OCPU, 24 GB — "Always Free eligible").
   Add ingress rules for TCP **80** and **443** to the subnet's security list.
2. On the server:
   ```bash
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
   sudo netfilter-persistent save
   curl -fsSL https://get.docker.com | sudo sh && sudo usermod -aG docker $USER   # then log out / in
   git clone <your repo> dataforge-lab && cd dataforge-lab
   sed -i 's/java-21-openjdk-amd64/java-21-openjdk-arm64/' backend/Dockerfile   # ARM server
   cp .env.example .env && nano .env   # Clerk keys, new DATAFORGE_SERVICE_TOKEN (openssl rand -hex 24),
                                        # SITE_DOMAIN=<ip-with-dashes>.sslip.io, CORS_ORIGINS=https://<same>
   docker compose -f docker-compose.yml -f docker-compose.prod.yml up --build -d
   docker compose exec backend python seed.py --with-ml
   ```
3. Open `https://<ip-with-dashes>.sslip.io`. `docker-compose.prod.yml` exposes only Caddy (80/443, automatic
   HTTPS); MongoDB and the API stay private.

### Azure (Terraform)

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars      # Clerk keys, region, toggles
az login
terraform init && terraform apply
```

Creates: resource group, **ADLS Gen2** (lake), **Event Hubs** (Kafka endpoint, one hub per topic), **Cosmos DB for MongoDB vCore**, **PostgreSQL Flexible Server**, **Azure Databricks**, **Azure Machine Learning** (MLflow tracking/registry), **Container Registry**, **Container Apps** (backend, frontend, Airflow), **Key Vault** (all secrets), Log Analytics. Apps use a managed identity (ACR pull, lake read/write, Key Vault, Azure ML).

Then:

1. GitHub → repo **Settings → Secrets and variables → Actions**: secrets `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` (an app registration with a federated credential for this repo and Contributor on the resource group); variables `ACR_NAME`, `RESOURCE_GROUP` from `terraform output`.
2. **Actions → Deploy to Azure → Run workflow**: builds and pushes the three images, rolls the Container Apps, smoke-tests `/api/health`. The first `terraform apply` references the `latest` tag, so run the workflow once and re-apply with `-var image_tag=<sha>` (or keep `latest`).
3. Seed once: `az containerapp exec -g <rg> -n dataforge-backend --command "python seed.py --with-ml"`.
4. Optional Spark on Databricks: `cd infra/databricks && databricks bundle deploy -t dev --var lake_uri=… --var eventhubs_bootstrap=…` (create a secret scope `dataforge` with `eventhubs-connection`).
5. Optional training inside Azure ML: `az ml job create -f infra/azureml/train-job.yml -g <rg> -w <workspace>`.

Costs: Databricks, Cosmos vCore M30 and Event Hubs Standard are the main items — set `enable_databricks=false` / `enable_azureml=false` for a cheaper dev environment and `terraform destroy` when done.

---

## 8. Troubleshooting

| Problem | Fix |
|---|---|
| UI stuck on "Initializing DATAFORGE…" | Clerk keys missing/invalid in `.env`; `curl localhost:8001/api/clerk/config` must show `"enabled": true` |
| `401 Not signed in` from scripts | send `Authorization: Bearer <DATAFORGE_SERVICE_TOKEN>` |
| Spark on native Windows: `HADOOP_HOME and hadoop.home.dir are unset` | download `winutils.exe` + `hadoop.dll` for Hadoop 3.3 into `C:\hadoop\bin`, set `HADOOP_HOME=C:\hadoop` and add `%HADOOP_HOME%\bin` to `PATH` — or use Docker (recommended) |
| Spark: `JAVA_HOME is not set` | install Java 17, set `JAVA_HOME` |
| Kafka consumer lag keeps growing | check `docker compose logs backend`; Kafka UI shows the `dataforge-bronze` group |
| MLflow page empty | run an experiment (MLOps tab) or `python seed.py --with-ml` |
| Docker build slow / OOM | raise Docker Desktop memory to 8 GB; build services one at a time |

## 9. Project layout

```
backend/
  engine/           generator, factory, stream (+ kafka_stream), medallion (pandas), spark_engine,
                    lake, warehouse, features, datascience, mlops, ai_agent, twin, simulator,
                    detect (XAI), knowledge, ml, ops (DataOps agents), narrate (LLM), report
  spark_jobs/       medallion_job.py (Bronze→Silver→Gold, Spark SQL), bronze_stream.py (Kafka→Bronze), session.py
  routers/          REST API (incl. platform, datascience, mlops, ai)
  tests/            pytest suites
frontend/           React app (new: src/pages/Platform.tsx)
airflow/            DAGs + image
infra/terraform/    Azure IaC · infra/databricks/ bundle · infra/azureml/ job
.github/workflows/  ci.yml, deploy-azure.yml
docs/               AUDIT_AND_PLAN.md, original template README
```
