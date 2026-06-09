"""
bronze_aml_webhook_ingestion.py
--------------------------------
Receives AML/PEP screening webhook callbacks via AWS API Gateway → Lambda,
lands raw payloads to S3, then ingests into Bronze Delta via Auto Loader.

Source  : AML/PEP Provider Webhook (JSON callbacks)
Target  : s3://mal-data/bronze/delta/aml/
Author  : Tirth Shah
"""

import json
import boto3
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, input_file_name, lit, sha2,
    concat_ws, col, get_json_object, to_date
)

# ── Config ────────────────────────────────────────────────────────────────────
S3_RAW_PATH        = "s3://mal-data/bronze/raw/aml/"
S3_BRONZE_PATH     = "s3://mal-data/bronze/delta/aml/"
S3_CHECKPOINT_PATH = "s3://mal-data/bronze/_checkpoints/aml"
S3_SCHEMA_PATH     = "s3://mal-data/bronze/_checkpoints/aml/schema"

# ── Lambda Handler (deployed separately) ─────────────────────────────────────
def lambda_handler(event, context):
    """
    AWS Lambda function triggered by API Gateway.
    Validates and lands raw AML webhook payload to S3.
    """
    s3_client = boto3.client("s3")
    bucket    = "mal-data"

    try:
        body    = json.loads(event.get("body", "{}"))
        payload = {
            "full_name":         body.get("full_name"),
            "date_of_birth":     body.get("date_of_birth"),
            "nationality":       body.get("nationality"),
            "is_pep":            body.get("is_pep", False),
            "is_sanctioned":     body.get("is_sanctioned", False),
            "aml_risk_score":    body.get("aml_risk_score"),
            "screening_id":      body.get("screening_id"),
            "screening_ts":      body.get("screening_ts", datetime.now(timezone.utc).isoformat()),
            "provider_ref":      body.get("provider_ref"),
        }

        # Write to S3 — one JSON file per callback
        key = f"bronze/raw/aml/{payload['screening_id']}_{int(datetime.now().timestamp())}.json"
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(payload),
            ContentType="application/json",
            ServerSideEncryption="aws:kms",
        )

        return {"statusCode": 200, "body": json.dumps({"status": "received", "key": key})}

    except Exception as e:
        return {"statusCode": 500, "body": json.dumps({"error": str(e)})}


# ── Spark Auto Loader Ingestion ───────────────────────────────────────────────
def ingest_aml_bronze():
    """
    Ingest AML JSON files from S3 raw zone into Bronze Delta table.
    """
    spark = SparkSession.builder \
        .appName("bronze_aml_webhook_ingestion") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    raw_df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", S3_SCHEMA_PATH)
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.maxFilesPerTrigger", 500)
            .load(S3_RAW_PATH)
    )

    bronze_df = (
        raw_df
        .withColumn("raw_payload",      col("_metadata.file_path"))
        .withColumn("ingestion_ts",     current_timestamp())
        .withColumn("source_file",      input_file_name())
        .withColumn("source_system",    lit("AML_PEP"))
        .withColumn("record_hash",      sha2(
            concat_ws("|",
                col("full_name"),
                col("date_of_birth"),
                col("screening_id"),
                col("screening_ts")
            ), 256
        ))
        .withColumn("bronze_load_date", to_date(current_timestamp()))
    )

    query = (
        bronze_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", S3_CHECKPOINT_PATH)
            .option("mergeSchema", "true")
            .partitionBy("bronze_load_date", "source_system")
            .trigger(availableNow=True)
            .start(S3_BRONZE_PATH)
    )

    query.awaitTermination()
    print(f"[AML Bronze] Ingestion complete. Records written to {S3_BRONZE_PATH}")


if __name__ == "__main__":
    ingest_aml_bronze()
