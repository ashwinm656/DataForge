"""SparkSession factory shared by the embedded engine and spark-submit / Databricks entry points."""

from __future__ import annotations

import os

_SESSION = None


def get_spark(app_name: str = "dataforge-medallion", master: str | None = None,
              driver_memory: str | None = None, shuffle_partitions: int | None = None):
    """Return a process-wide SparkSession. On Databricks the cluster session is reused
    and master/memory settings are ignored."""
    global _SESSION
    if _SESSION is not None:
        return _SESSION
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    if not os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        builder = (builder.master(master or os.environ.get("SPARK_MASTER_URL", "local[2]"))
                   .config("spark.driver.memory", driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
                   .config("spark.ui.enabled", os.environ.get("SPARK_UI_ENABLED", "false"))
                   .config("spark.ui.showConsoleProgress", "false"))
        packages = os.environ.get("SPARK_JARS_PACKAGES")  # e.g. hadoop-azure (ADLS) / spark-sql-kafka
        if packages:
            builder = builder.config("spark.jars.packages", packages)
    builder = (builder
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", str(shuffle_partitions or os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")))
               .config("spark.sql.adaptive.enabled", "true")
               .config("spark.sql.execution.arrow.pyspark.enabled", "true")
               .config("spark.sql.parquet.compression.codec", "zstd"))
    account = os.environ.get("AZURE_STORAGE_ACCOUNT_NAME")
    key = os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
    if account and key:  # ADLS Gen2 via the ABFS driver (Databricks uses its own credential passthrough)
        builder = builder.config(f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net", key)
    _SESSION = builder.getOrCreate()
    _SESSION.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return _SESSION


def stop_spark() -> None:
    global _SESSION
    if _SESSION is not None:
        _SESSION.stop()
        _SESSION = None
