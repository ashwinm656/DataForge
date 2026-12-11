"""Central runtime settings for DATAFORGE.

Every integration is switched by an environment variable so the same code runs in
three shapes:

* **lite** (default, laptop / single server): Mongo capped-collection stream +
  pandas medallion + local Parquet lake + local MLflow (sqlite). No extra servers.
* **full** (Docker Compose): Kafka stream + Spark medallion + Postgres warehouse +
  MLflow server + Airflow.
* **azure**: Event Hubs (Kafka protocol) + Spark/Databricks + ADLS Gen2 lake +
  Azure Database for PostgreSQL + Azure ML (MLflow-compatible tracking).

Read settings through `get_settings()`; tests call `reset_settings()` after
changing the environment.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent

STREAM_BACKENDS = ("mongo", "kafka")
PROCESSING_ENGINES = ("pandas", "spark")


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _choice(name: str, default: str, allowed: tuple[str, ...]) -> str:
    val = (os.environ.get(name) or default).strip().lower()
    if val not in allowed:
        raise ValueError(f"{name}={val!r} is not one of {allowed}")
    return val


@dataclass(frozen=True)
class Settings:
    # --- streaming --------------------------------------------------------
    stream_backend: str = "mongo"
    kafka_bootstrap: str = "localhost:9092"
    kafka_topic_prefix: str = "dataforge."
    kafka_consumer_group: str = "dataforge-bronze"
    kafka_security_protocol: str = "PLAINTEXT"      # SASL_SSL for Azure Event Hubs
    kafka_sasl_mechanism: str = ""                   # PLAIN for Event Hubs
    kafka_sasl_username: str = ""                    # "$ConnectionString" for Event Hubs
    kafka_sasl_password: str = ""                    # the Event Hubs connection string
    # --- processing -------------------------------------------------------
    processing_engine: str = "pandas"
    spark_master: str = "local[2]"
    spark_driver_memory: str = "2g"
    spark_shuffle_partitions: int = 8
    # --- lakehouse (Parquet) ----------------------------------------------
    lake_enabled: bool = True
    lake_uri: str = str(BACKEND_DIR / "data" / "lake")   # or abfss://lake@<acct>.dfs.core.windows.net
    lake_storage_options: dict = field(default_factory=dict)
    # --- warehouse (PostgreSQL, optional) ---------------------------------
    warehouse_url: str = ""                            # postgresql+psycopg://user:pw@host:5432/dataforge
    # --- MLOps ------------------------------------------------------------
    mlflow_tracking_uri: str = f"sqlite:///{BACKEND_DIR / 'data' / 'mlflow.db'}"
    mlflow_artifact_root: str = str(BACKEND_DIR / "data" / "mlartifacts")
    mlflow_experiment_prefix: str = "dataforge"
    # --- service-to-service auth (Airflow, CI smoke tests) ---------------
    service_token: str = ""

    @property
    def lake_is_local(self) -> bool:
        return "://" not in self.lake_uri or self.lake_uri.startswith("file://")

    def public(self) -> dict:
        """Settings safe to show in the UI (no secrets, no credentials in URLs)."""
        wh = self.warehouse_url
        if "@" in wh:
            wh = wh.split("://", 1)[0] + "://***@" + wh.split("@", 1)[1]
        return {
            "stream_backend": self.stream_backend,
            "kafka_bootstrap": self.kafka_bootstrap if self.stream_backend == "kafka" else None,
            "kafka_security_protocol": self.kafka_security_protocol if self.stream_backend == "kafka" else None,
            "processing_engine": self.processing_engine,
            "spark_master": self.spark_master if self.processing_engine == "spark" else None,
            "lake_enabled": self.lake_enabled,
            "lake_uri": self.lake_uri if self.lake_enabled else None,
            "warehouse": wh or None,
            "mlflow_tracking_uri": self.mlflow_tracking_uri.split("@")[-1],
            "service_token_configured": bool(self.service_token),
        }


def _storage_options() -> dict:
    """fsspec options for remote lakes (ADLS Gen2 via adlfs)."""
    opts: dict = {}
    if os.environ.get("AZURE_STORAGE_ACCOUNT_NAME"):
        opts["account_name"] = os.environ["AZURE_STORAGE_ACCOUNT_NAME"]
    if os.environ.get("AZURE_STORAGE_ACCOUNT_KEY"):
        opts["account_key"] = os.environ["AZURE_STORAGE_ACCOUNT_KEY"]
    elif os.environ.get("AZURE_STORAGE_ACCOUNT_NAME"):
        opts["anon"] = False  # DefaultAzureCredential (managed identity on Azure)
    return opts


def _lake_uri(raw: str) -> str:
    """Remote URIs pass through; local paths (relative, ~, Windows back-slashes) become
    absolute forward-slash paths that pyarrow and Spark both accept on every OS."""
    raw = raw.strip()
    if "://" in raw and not raw.startswith("file://"):
        return raw.rstrip("/")
    return Path(raw.removeprefix("file://")).expanduser().resolve().as_posix()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    d = Settings()
    return Settings(
        stream_backend=_choice("DATAFORGE_STREAM_BACKEND", d.stream_backend, STREAM_BACKENDS),
        kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", d.kafka_bootstrap),
        kafka_topic_prefix=os.environ.get("KAFKA_TOPIC_PREFIX", d.kafka_topic_prefix),
        kafka_consumer_group=os.environ.get("KAFKA_CONSUMER_GROUP", d.kafka_consumer_group),
        kafka_security_protocol=os.environ.get("KAFKA_SECURITY_PROTOCOL", d.kafka_security_protocol),
        kafka_sasl_mechanism=os.environ.get("KAFKA_SASL_MECHANISM", d.kafka_sasl_mechanism),
        kafka_sasl_username=os.environ.get("KAFKA_SASL_USERNAME", d.kafka_sasl_username),
        kafka_sasl_password=os.environ.get("KAFKA_SASL_PASSWORD", d.kafka_sasl_password),
        processing_engine=_choice("DATAFORGE_PROCESSING_ENGINE", d.processing_engine, PROCESSING_ENGINES),
        spark_master=os.environ.get("SPARK_MASTER_URL", d.spark_master),
        spark_driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", d.spark_driver_memory),
        spark_shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", d.spark_shuffle_partitions)),
        lake_enabled=_bool("DATAFORGE_LAKE_ENABLED", d.lake_enabled),
        lake_uri=_lake_uri(os.environ.get("DATAFORGE_LAKE_URI", d.lake_uri)),
        lake_storage_options=_storage_options(),
        warehouse_url=os.environ.get("DATAFORGE_WAREHOUSE_URL", d.warehouse_url),
        mlflow_tracking_uri=os.environ.get("MLFLOW_TRACKING_URI", d.mlflow_tracking_uri),
        mlflow_artifact_root=os.environ.get("MLFLOW_ARTIFACT_ROOT", d.mlflow_artifact_root),
        mlflow_experiment_prefix=os.environ.get("MLFLOW_EXPERIMENT_PREFIX", d.mlflow_experiment_prefix),
        service_token=os.environ.get("DATAFORGE_SERVICE_TOKEN", d.service_token),
    )


def reset_settings() -> None:
    get_settings.cache_clear()
