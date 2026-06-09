"""
bronze_internal_cdc.py
-----------------------
Captures PostgreSQL change events from the Internal Customer DB via
Debezium CDC → Kafka → Kafka Connect S3 Sink → Bronze Delta Auto Loader.

Source  : Internal PostgreSQL (Debezium CDC → Kafka topic: mal.internal.customers)
Target  : s3://mal-data/bronze/delta/internal/
Author  : Tirth Shah
"""

import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, lit, sha2, concat_ws, col,
    get_json_object, to_date, when
)

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP    = "kafka-broker-1:9092,kafka-broker-2:9092"
KAFKA_TOPIC        = "mal.internal.customers"
S3_BRONZE_PATH     = "s3://mal-data/bronze/delta/internal/"
S3_CHECKPOINT_PATH = "s3://mal-data/bronze/_checkpoints/internal"


# ── Debezium Kafka Schema (reference) ─────────────────────────────────────────
DEBEZIUM_KAFKA_SCHEMA = """
{
  "schema": {
    "type": "struct",
    "fields": [
      {"field": "before", "type": "struct"},
      {"field": "after",  "type": "struct"},
      {"field": "op",     "type": "string"},   // c=create, u=update, d=delete, r=read
      {"field": "ts_ms",  "type": "int64"}
    ]
  }
}
"""


# ── Spark Kafka Reader ────────────────────────────────────────────────────────
def ingest_internal_cdc_bronze():
    """
    Read Debezium CDC events from Kafka and write to Bronze Delta.
    Captures create (c), update (u), and delete (d) operations.
    """
    spark = SparkSession.builder \
        .appName("bronze_internal_cdc") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    # Read from Kafka
    raw_df = (
        spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "latest")
            .option("kafka.security.protocol", "SSL")
            .option("failOnDataLoss", "false")
            .load()
    )

    # Parse Debezium envelope
    cdc_df = (
        raw_df
        .withColumn("raw_value",          col("value").cast("string"))
        .withColumn("cdc_op",             get_json_object(col("raw_value"), "$.op"))
        .withColumn("internal_uuid",      get_json_object(col("raw_value"), "$.after.internal_uuid"))
        .withColumn("full_name",          get_json_object(col("raw_value"), "$.after.full_name"))
        .withColumn("emirates_id",        get_json_object(col("raw_value"), "$.after.emirates_id"))
        .withColumn("phone",              get_json_object(col("raw_value"), "$.after.phone"))
        .withColumn("email",              get_json_object(col("raw_value"), "$.after.email"))
        .withColumn("date_of_birth",      get_json_object(col("raw_value"), "$.after.date_of_birth"))
        .withColumn("nationality",        get_json_object(col("raw_value"), "$.after.nationality"))
        .withColumn("kyc_status",         get_json_object(col("raw_value"), "$.after.kyc_status"))
        .withColumn("account_created_at", get_json_object(col("raw_value"), "$.after.account_created_at"))
        .withColumn("cdc_event_ts",       (col("timestamp").cast("long") / 1000).cast("timestamp"))
        .withColumn("ingestion_ts",       current_timestamp())
        .withColumn("source_system",      lit("INTERNAL_DB"))
        .withColumn("cdc_operation",      when(col("cdc_op") == "c", "INSERT")
                                          .when(col("cdc_op") == "u", "UPDATE")
                                          .when(col("cdc_op") == "d", "DELETE")
                                          .otherwise("READ"))
        .withColumn("record_hash",        sha2(
            concat_ws("|",
                col("internal_uuid"),
                col("emirates_id"),
                col("phone"),
                col("email"),
                col("cdc_event_ts").cast("string")
            ), 256
        ))
        .withColumn("bronze_load_date",   to_date(current_timestamp()))
        .drop("value", "key", "topic", "partition", "offset", "timestamp", "timestampType")
    )

    query = (
        cdc_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", S3_CHECKPOINT_PATH)
            .option("mergeSchema", "true")
            .partitionBy("bronze_load_date", "source_system")
            .trigger(processingTime="30 seconds")
            .start(S3_BRONZE_PATH)
    )

    query.awaitTermination()


if __name__ == "__main__":
    ingest_internal_cdc_bronze()
