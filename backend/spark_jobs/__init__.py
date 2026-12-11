"""PySpark jobs for DATAFORGE.

Pure Spark code with no FastAPI/Mongo imports, so the same files run:
* embedded in the backend (`DATAFORGE_PROCESSING_ENGINE=spark`, local[*] or a cluster master),
* with `spark-submit` against a Spark cluster,
* as Azure Databricks jobs (see infra/databricks/databricks.yml).
"""
