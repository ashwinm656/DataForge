# DATAFORGE — Repository audit and technology integration plan

_Phase 1 deliverable: audit of the original codebase._

## 1. What the repository actually contains

| Area | Implemented (verified by reading the code and running it) |
|---|---|
| Synthetic data factory | `engine/generator.py`: deterministic (sha256 seed → numpy RNG, uuid5 ids), 6 scenarios, suppliers → products → customers → orders/items → shipments → payments → incidents. Historical, scheduled and continuous runs in `engine/factory.py`. |
| Streaming | `engine/stream.py`: a Kafka-*style* log on a 512 MB capped Mongo collection with offsets/lag in `stream_status`. **No Kafka.** |
| Medallion | `engine/medallion.py`: pandas silver cleaning (dedupe, FK checks, quarantine with reasons, total recompute), gold daily metrics / Customer-360 / supplier scorecard, watermarks. **No Spark, no Parquet** — every layer is a Mongo collection. |
| Analytics | `routers/analytics.py`, `engine/twin.py` (KPI twin), `engine/simulator.py` (fitted elasticity / delay response). |
| ML | `engine/ml.py`: hand-written numpy models (Holt ETS, OLS, logistic GD, k-means, MAD z-score), PSI drift, versioning by `superseded` status. **No scikit-learn, XGBoost, statsmodels or MLflow.** |
| XAI / agents | `engine/detect.py` (robust-z anomalies + facts/hypotheses investigations), `engine/ops.py` (4 rule-based agents with approval gate), `engine/narrate.py` (LLM narration with deterministic fallback). The LLM is used for **narration only** — no tool use. |
| Knowledge graph | `engine/knowledge.py`: nodes/edges in Mongo, BFS impact analysis. |
| Auth | Clerk sign-in; every data router requires a session. No machine (service) auth. |
| Frontend | 10 pages, React 19 + TS + Vite + Tailwind 4 + shadcn + TanStack Query + Recharts. |
| Tests | Fixtures only (`backend/tests/conftest.py`, `tests/fixtures`). **Zero test cases.** |
| Infra | None: no Dockerfile, Compose, CI, IaC. README is the starter-template text. |

## 2. Gaps and compatibility issues found

1. `engine/narrate.py` hard-imported a vendor LLM SDK that is not on PyPI, so the backend **could not start in a clean environment** (fixed: dependency-free optional LLM hook with deterministic fallback).
2. `requirements.txt` pinned that non-PyPI SDK → `pip install` failed in Docker/CI (fixed: removed).
3. Capped collections are unsupported by Azure Cosmos DB for MongoDB → the Mongo stream cannot be the Azure stream (resolved: Event Hubs via the Kafka backend).
4. Airflow and CI cannot call the API: Clerk sessions only (fixed: `DATAFORGE_SERVICE_TOKEN` bearer for machine callers).
5. Python 3.13 runtime: PySpark 4.x, MLflow 3.x, XGBoost 3.x, statsmodels 0.15 all support it; Airflow runs in its **own image** (its pinned dependency set conflicts with FastAPI's), talking to the backend over HTTP.
6. PySpark needs Java 17+ (the backend Docker image installs OpenJDK 17 headless).

## 3. Integration decisions (each technology has one defined job)

| Technology | Purpose in DATAFORGE | Where |
|---|---|---|
| **Kafka** (aiokafka) | Event transport between the factory and Bronze. Topic per entity (`dataforge.orders` …), key = entity id, consumer group commits offsets after Bronze landing. Same client talks to **Azure Event Hubs** over SASL_SSL. | `engine/streaming/kafka_backend.py` |
| Mongo capped stream | Kept as the `lite` backend (laptops / single servers without Kafka). | `engine/stream.py` |
| **Parquet** (pyarrow) | The analytical lakehouse: `bronze/`, `silver/`, `gold/`, `features/`, `quarantine/`. Local path or `abfss://` (ADLS Gen2). | `engine/lake.py` |
| **Spark / PySpark** | Distributed Bronze→Silver→Gold engine selected by `DATAFORGE_PROCESSING_ENGINE=spark`. Reads Bronze Parquet, writes Silver/Gold Parquet, gold KPIs in **Spark SQL**, then publishes serving tables to Mongo so every existing feature keeps working. Same job code runs on Databricks. | `spark_jobs/` + `engine/spark_engine.py` |
| pandas medallion | Kept as the `lite` engine (unchanged logic) and now also exports its layers to Parquet. | `engine/medallion.py` |
| **PostgreSQL** | Dimensional warehouse only: star schema (`dim_*`, `fact_*`) loaded from the lake, serving named **SQL** reports. Optional; Mongo stays the operational store. | `engine/warehouse.py` |
| **SciPy / statsmodels** | EDA, hypothesis tests (χ², Welch t, Mann-Whitney, Kruskal-Wallis, ANOVA), logit/OLS inference, STL decomposition, ADF stationarity, SARIMAX/ETS forecasts, A/B testing (z-test, CIs, power, SRM). | `engine/datascience.py` |
| **scikit-learn / XGBoost** | Candidate models compared against the existing numpy baselines with time-ordered splits; champion promoted. | `engine/mlops.py` |
| **MLflow** | Experiment tracking (params, metrics, artifacts), model registry with `champion` alias, versioning. sqlite locally, server in Compose, Azure ML workspace in Azure. | `engine/mlops.py` |
| Drift / monitoring | Existing PSI kept; adds KS tests (SciPy) and live **performance** monitoring of the champion on newly labelled data. | `engine/mlops.py` |
| **Airflow** | Orchestrates scheduled pipeline runs, nightly retraining with a drift branch, and parameterised backfills, with retries/backoff. Calls the backend API with the service token. | `airflow/dags/` |
| AI agent | Tool-using analyst: the LLM picks tools (SQL report, KPI lookup, anomaly list, investigation, model metrics, drift, lineage); every answer cites tool outputs. Deterministic planner when no LLM. | `engine/ai_agent.py` |
| Docker / Compose | `lite`, `kafka`, `spark`, `warehouse`, `mlflow`, `airflow` profiles. | `docker-compose.yml` |
| GitHub Actions | CI (backend tests incl. Spark, frontend typecheck/lint/build, terraform validate, image builds) and manual CD to Azure Container Apps. | `.github/workflows/` |
| Terraform | Azure: RG, ADLS Gen2, Event Hubs (Kafka), Databricks, Azure ML, PostgreSQL Flexible, Cosmos DB (Mongo vCore), ACR, Container Apps, Key Vault, Log Analytics. | `infra/terraform/` |

Deliberately **not** added: a second message broker, a second ML tracker, dbt, Redis, Kubernetes manifests — none has a job the stack above doesn't already do.

## 4. Data flow after the upgrade

```
Synthetic Generator ─► Stream backend (Kafka | Event Hubs | Mongo capped)
                           │ consumer group, offsets committed after landing
                           ▼
                 Bronze (Mongo hot log + Parquet lake/bronze)
                           │  engine = pandas | Spark
                           ▼
            Silver Parquet + Mongo serving ─► Gold Parquet (Spark SQL) + Mongo serving
                           │                          │
                           ▼                          ▼
          Data Science (EDA, tests, A/B)     Postgres star schema (SQL reports)
                           │
                           ▼
        ML (numpy baselines + sklearn + XGBoost) ─► MLflow tracking/registry ─► drift + performance monitoring
                           │
                           ▼
           AI analyst agent (tools over all of the above) + XAI investigations
```

## 5. Resource requirements

| Profile | Containers | RAM (approx.) |
|---|---|---|
| lite | mongo, backend, frontend | 2 GB |
| + kafka | + kafka (KRaft, single node) | +1 GB |
| + spark (local mode inside backend) | none extra | +2 GB for the driver |
| + warehouse, mlflow | + postgres, mlflow | +0.7 GB |
| + airflow | + airflow (standalone) | +1.5 GB |

Full stack on one machine: ~8 GB RAM, 4 CPUs recommended (Docker Desktop on Windows: raise the WSL2 memory limit).
