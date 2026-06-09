"""
bronze_fraud_api_ingestion.py
------------------------------
Polls the Fraud Detection REST API and lands responses into the
Bronze Delta table via AWS Kinesis and Databricks Auto Loader.

Source  : Fraud Detection REST API (real-time JSON)
Target  : s3://mal-data/bronze/delta/fraud/
Author  : Tirth Shah
"""

import os
import json
import time
import boto3
import requests
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, input_file_name, lit, sha2, concat_ws, col, to_date
)

# ── Config ────────────────────────────────────────────────────────────────────
FRAUD_API_URL      = os.getenv("FRAUD_API_URL", "https://fraud-provider.example.com/v1/score")
FRAUD_API_KEY      = os.getenv("FRAUD_API_KEY")
KINESIS_STREAM     = "mal-fraud-events"
AWS_REGION         = "me-south-1"
S3_BRONZE_PATH     = "s3://mal-data/bronze/delta/fraud/"
S3_CHECKPOINT_PATH = "s3://mal-data/bronze/_checkpoints/fraud"
POLL_INTERVAL_SECS = 5
BATCH_SIZE         = 100

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("bronze_fraud_api_ingestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

kinesis_client = boto3.client("kinesis", region_name=AWS_REGION)


# ── Fraud API Poller ──────────────────────────────────────────────────────────
def fetch_fraud_scores(customer_ids: list) -> list:
    """
    Call Fraud Detection REST API for a batch of customer identifiers.
    Returns list of JSON score records.
    """
    headers = {
        "Authorization": f"Bearer {FRAUD_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {"customer_ids": customer_ids, "requested_at": datetime.now(timezone.utc).isoformat()}

    response = requests.post(FRAUD_API_URL, headers=headers, json=payload, timeout=10)
    response.raise_for_status()
    return response.json().get("scores", [])


def push_to_kinesis(records: list):
    """
    Push fraud score records to Kinesis for streaming ingestion into Bronze.
    """
    kinesis_records = [
        {
            "Data": json.dumps(r).encode("utf-8"),
            "PartitionKey": r.get("phone", "unknown"),
        }
        for r in records
    ]
    # Kinesis PutRecords supports up to 500 records per call
    for i in range(0, len(kinesis_records), 500):
        kinesis_client.put_records(
            StreamName=KINESIS_STREAM,
            Records=kinesis_records[i:i + 500],
        )
    print(f"[Fraud API] Pushed {len(kinesis_records)} records to Kinesis")


# ── Bronze Auto Loader Reader ─────────────────────────────────────────────────
def ingest_fraud_bronze():
    """
    Read fraud events from Kinesis via Auto Loader and write to Bronze Delta.
    """
    raw_df = (
        spark.readStream
            .format("kinesis")
            .option("streamName", KINESIS_STREAM)
            .option("region", AWS_REGION)
            .option("initialPosition", "LATEST")
            .load()
    )

    from pyspark.sql.functions import get_json_object

    parsed_df = (
        raw_df
        .withColumn("raw_payload",    col("data").cast("string"))
        .withColumn("phone",          get_json_object(col("raw_payload"), "$.phone"))
        .withColumn("email",          get_json_object(col("raw_payload"), "$.email"))
        .withColumn("fraud_score",    get_json_object(col("raw_payload"), "$.fraud_score"))
        .withColumn("risk_band",      get_json_object(col("raw_payload"), "$.risk_band"))
        .withColumn("device_fingerprint", get_json_object(col("raw_payload"), "$.device_fingerprint"))
        .withColumn("ip_country",     get_json_object(col("raw_payload"), "$.ip_country"))
        .withColumn("scored_at",      get_json_object(col("raw_payload"), "$.scored_at"))
        .withColumn("ingestion_ts",   current_timestamp())
        .withColumn("source_system",  lit("FRAUD_API"))
        .withColumn("record_hash",    sha2(
            concat_ws("|", col("phone"), col("email"), col("fraud_score"), col("scored_at")), 256
        ))
        .withColumn("bronze_load_date", to_date(current_timestamp()))
        .drop("data", "partitionKey", "sequenceNumber", "approximateArrivalTimestamp", "shardId")
    )

    query = (
        parsed_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", S3_CHECKPOINT_PATH)
            .partitionBy("bronze_load_date", "source_system")
            .trigger(processingTime="10 seconds")
            .start(S3_BRONZE_PATH)
    )

    query.awaitTermination()


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    ingest_fraud_bronze()
