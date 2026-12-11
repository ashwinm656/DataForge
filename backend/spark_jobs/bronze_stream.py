"""Spark Structured Streaming: Kafka / Azure Event Hubs → Bronze Parquet.

Cluster-scale alternative to the backend's aiokafka consumer for deployments where
ingestion runs on Spark (Azure Databricks, or a Spark cluster with the
`org.apache.spark:spark-sql-kafka-0-10` package). Output is the same Bronze layout
the backend writes (`<lake>/bronze/events/topic=…/ingest_date=…`), so
`medallion_job.py` processes either source unchanged. Exactly-once file output
comes from the streaming checkpoint (`<lake>/_checkpoints/bronze_events`).

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \\
        spark_jobs/bronze_stream.py --lake /data/lake --bootstrap kafka:9092 [--once]
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

RECORD = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("topic", T.StringType()),
    T.StructField("type", T.StringType()), T.StructField("entity_id", T.StringType()),
    T.StructField("payload", T.StringType()),  # kept as raw JSON text (schema-on-read in Silver)
    T.StructField("occurred_at", T.StringType()), T.StructField("seed", T.StringType()),
])


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Kafka source rows (key, value, topic, partition, offset, timestamp) → Bronze rows.
    Pure transformation — unit-tested with a static DataFrame."""
    parsed = kafka_df.select(
        F.from_json(F.col("value").cast("string"), RECORD, {"mode": "PERMISSIVE"}).alias("r"),
        F.get_json_object(F.col("value").cast("string"), "$.payload").alias("payload_json"),
        "partition", "offset", F.col("timestamp").alias("kafka_ts"))
    return (parsed
            .where(F.col("r.event_id").isNotNull())
            .select(
                F.col("r.event_id").alias("event_id"), F.col("r.topic").alias("topic"),
                F.col("r.type").alias("type"), F.coalesce(F.col("r.entity_id"), F.lit("")).alias("entity_id"),
                F.coalesce(F.col("payload_json"), F.lit("{}")).alias("payload"),
                F.to_timestamp(F.col("r.occurred_at")).alias("occurred_at"),
                F.coalesce(F.col("r.seed"), F.lit("")).alias("seed"),
                F.lit(True).alias("via_stream"),
                F.current_timestamp().alias("ingested_at"),
                F.concat_ws("-", F.lit("stream"), F.date_format(F.col("kafka_ts"), "yyyyMMddHH")).alias("batch_id"),
                F.col("offset").alias("seq"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd").alias("ingest_date")))


def kafka_options(bootstrap: str, topic_prefix: str) -> dict:
    opts = {"kafka.bootstrap.servers": bootstrap, "subscribePattern": f"{topic_prefix.replace('.', '[.]')}.*",
            "startingOffsets": "earliest", "failOnDataLoss": "false", "maxOffsetsPerTrigger": "200000"}
    conn = os.environ.get("EVENTHUBS_CONNECTION_STRING")
    if conn:  # Azure Event Hubs Kafka endpoint
        jaas = ('org.apache.kafka.common.security.plain.PlainLoginModule required '
                f'username="$ConnectionString" password="{conn}";')
        opts.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": "PLAIN",
                     "kafka.sasl.jaas.config": jaas})
    return opts


def main() -> None:
    from spark_jobs.session import get_spark

    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--topic-prefix", default=os.environ.get("KAFKA_TOPIC_PREFIX", "dataforge."))
    ap.add_argument("--once", action="store_true", help="process what is available, then stop (Airflow / jobs)")
    args = ap.parse_args()
    spark = get_spark("dataforge-bronze-stream")
    source = spark.readStream.format("kafka").options(**kafka_options(args.bootstrap, args.topic_prefix)).load()
    lake = args.lake.rstrip("/")
    writer = (to_bronze(source).writeStream.format("parquet")
              .option("path", f"{lake}/bronze/events")
              .option("checkpointLocation", f"{lake}/_checkpoints/bronze_events")
              .partitionBy("topic", "ingest_date"))
    query = writer.trigger(availableNow=True).start() if args.once else writer.trigger(processingTime="30 seconds").start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
