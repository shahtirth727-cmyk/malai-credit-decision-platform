"""
bronze_aecb_ingestion.py
------------------------
Ingests UAE Credit Bureau (AECB) XML files delivered via SFTP into the
Bronze Delta table using Databricks Auto Loader with schema evolution.

Source  : AECB SFTP → AWS S3 (s3://mal-data/bronze/raw/aecb/)
Target  : s3://mal-data/bronze/delta/aecb/
Format  : XML → Parsed → Delta (append-only, partitioned by date)
Author  : Tirth Shah
"""

import xml.etree.ElementTree as ET
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, input_file_name, lit,
    sha2, concat_ws, col, udf, to_date
)
from pyspark.sql.types import StructType, StructField, StringType

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("bronze_aecb_ingestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Config ────────────────────────────────────────────────────────────────────
S3_RAW_PATH        = "s3://mal-data/bronze/raw/aecb/"
S3_BRONZE_PATH     = "s3://mal-data/bronze/delta/aecb/"
S3_CHECKPOINT_PATH = "s3://mal-data/bronze/_checkpoints/aecb"
S3_SCHEMA_PATH     = "s3://mal-data/bronze/_checkpoints/aecb/schema"


# ── XML Parser UDF ────────────────────────────────────────────────────────────
def parse_aecb_record(xml_str: str) -> dict:
    """
    Parse a single AECB XML record into a flat dictionary.
    Returns None values for missing fields rather than raising.
    """
    try:
        root = ET.fromstring(xml_str)
        return {
            "emirates_id":        root.findtext(".//EmiratesID"),
            "full_name":          root.findtext(".//FullName"),
            "date_of_birth":      root.findtext(".//DateOfBirth"),
            "credit_score":       root.findtext(".//CreditScore"),
            "outstanding_debt":   root.findtext(".//OutstandingDebtAED"),
            "active_loans":       root.findtext(".//ActiveLoans"),
            "delinquency_flag":   root.findtext(".//DelinquencyFlag"),
            "bureau_report_date": root.findtext(".//ReportDate"),
            "raw_payload":        xml_str,
        }
    except ET.ParseError:
        return {k: None for k in [
            "emirates_id", "full_name", "date_of_birth", "credit_score",
            "outstanding_debt", "active_loans", "delinquency_flag",
            "bureau_report_date", "raw_payload"
        ]}


parsed_schema = StructType([
    StructField("emirates_id",        StringType(), True),
    StructField("full_name",          StringType(), True),
    StructField("date_of_birth",      StringType(), True),
    StructField("credit_score",       StringType(), True),
    StructField("outstanding_debt",   StringType(), True),
    StructField("active_loans",       StringType(), True),
    StructField("delinquency_flag",   StringType(), True),
    StructField("bureau_report_date", StringType(), True),
    StructField("raw_payload",        StringType(), True),
])

parse_udf = udf(parse_aecb_record, parsed_schema)


# ── Ingest via Auto Loader ────────────────────────────────────────────────────
def ingest_aecb_bronze():
    """
    Stream AECB XML files from S3 into the Bronze Delta table.
    Uses Auto Loader (cloudFiles) for fault-tolerant, incremental ingestion.
    """
    raw_df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "text")
            .option("cloudFiles.schemaLocation", S3_SCHEMA_PATH)
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.maxFilesPerTrigger", 1000)
            .load(S3_RAW_PATH)
    )

    # Parse XML and flatten
    parsed_df = raw_df.withColumn("parsed", parse_udf(col("value")))

    for field in parsed_schema.fieldNames():
        parsed_df = parsed_df.withColumn(field, col(f"parsed.{field}"))

    parsed_df = parsed_df.drop("parsed", "value")

    # Add Bronze audit metadata
    bronze_df = (
        parsed_df
        .withColumn("ingestion_ts",     current_timestamp())
        .withColumn("source_file",      input_file_name())
        .withColumn("source_system",    lit("AECB"))
        .withColumn("record_hash",      sha2(
            concat_ws("|",
                col("emirates_id"),
                col("credit_score"),
                col("bureau_report_date")
            ), 256
        ))
        .withColumn("bronze_load_date", to_date(current_timestamp()))
    )

    # Write to Bronze Delta — append only, partitioned by date and source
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
    print(f"[AECB Bronze] Ingestion complete. Records written to {S3_BRONZE_PATH}")


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    ingest_aecb_bronze()
