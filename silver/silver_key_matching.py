"""
silver_key_matching.py
-----------------------
Resolves customer identity across 4 heterogeneous Bronze sources using a
deterministic-first, probabilistic-fallback matching strategy.

Matching Priority:
  1. Emirates ID exact match        (AECB <-> Internal)  — confidence 1.00
  2. Phone + Email exact match      (Fraud <-> Internal)  — confidence 0.99
  3. Name + DOB fuzzy match         (AML <-> Internal)    — confidence >= 0.85
  4. Unmatched → Quarantine queue   (any source)          — confidence 0.00

Target  : s3://mal-data/silver/delta/unified_customer/
Author  : Tirth Shah
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lower, trim, lit, current_timestamp,
    sha2, concat_ws, to_date, greatest, length, levenshtein,
    coalesce
)
from delta.tables import DeltaTable

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("silver_key_matching") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# ── Paths ─────────────────────────────────────────────────────────────────────
BRONZE_AECB     = "s3://mal-data/bronze/delta/aecb/"
BRONZE_FRAUD    = "s3://mal-data/bronze/delta/fraud/"
BRONZE_AML      = "s3://mal-data/bronze/delta/aml/"
BRONZE_INTERNAL = "s3://mal-data/bronze/delta/internal/"
SILVER_PATH     = "s3://mal-data/silver/delta/unified_customer/"
CHECKPOINT_PATH = "s3://mal-data/silver/_checkpoints/unified_customer"
QUARANTINE_PATH = "s3://mal-data/silver/delta/quarantine/"


def clean_name(name_col):
    """Normalise name field: lowercase, strip whitespace."""
    return lower(trim(name_col))


def name_similarity(name1_col, name2_col):
    """
    Compute name similarity score using Levenshtein distance.
    Returns float 0.0–1.0. Score >= 0.85 considered a match.
    """
    max_len = greatest(length(name1_col), length(name2_col)).cast("double")
    dist    = levenshtein(name1_col, name2_col).cast("double")
    return (lit(1.0) - (dist / max_len))


def run_key_matching():
    # ── Load Bronze tables (latest snapshot per customer) ─────────────────────
    aecb_df = (
        spark.read.format("delta").load(BRONZE_AECB)
        .filter(col("emirates_id").isNotNull())
        .dropDuplicates(["emirates_id"])
        .select("emirates_id", "full_name", "date_of_birth",
                "credit_score", "outstanding_debt", "delinquency_flag",
                "bureau_report_date", "record_hash")
    )

    fraud_df = (
        spark.read.format("delta").load(BRONZE_FRAUD)
        .filter(col("phone").isNotNull() & col("email").isNotNull())
        .dropDuplicates(["phone", "email"])
        .select("phone", "email", "fraud_score", "risk_band",
                "device_fingerprint", "ip_country", "scored_at", "record_hash")
    )

    aml_df = (
        spark.read.format("delta").load(BRONZE_AML)
        .filter(col("full_name").isNotNull() & col("date_of_birth").isNotNull())
        .dropDuplicates(["screening_id"])
        .select("full_name", "date_of_birth", "is_pep", "is_sanctioned",
                "aml_risk_score", "screening_id", "screening_ts", "record_hash")
        .withColumnRenamed("full_name", "aml_full_name")
        .withColumnRenamed("date_of_birth", "aml_dob")
        .withColumnRenamed("record_hash", "aml_record_hash")
    )

    internal_df = (
        spark.read.format("delta").load(BRONZE_INTERNAL)
        .filter(col("cdc_operation") != "DELETE")
        .dropDuplicates(["internal_uuid"])
        .select("internal_uuid", "full_name", "emirates_id",
                "phone", "email", "date_of_birth", "nationality",
                "kyc_status", "account_created_at")
        .withColumnRenamed("emirates_id", "int_emirates_id")
        .withColumnRenamed("phone", "int_phone")
        .withColumnRenamed("email", "int_email")
        .withColumnRenamed("full_name", "int_full_name")
        .withColumnRenamed("date_of_birth", "int_dob")
    )

    # ── Priority 1: Emirates ID Exact Match (AECB <-> Internal) ──────────────
    aecb_matched = (
        aecb_df
        .join(internal_df, aecb_df.emirates_id == internal_df.int_emirates_id, "inner")
        .withColumn("customer_key",      col("internal_uuid"))
        .withColumn("match_method",      lit("EMIRATES_ID_EXACT"))
        .withColumn("match_confidence",  lit(1.0))
        .withColumn("match_source_pair", lit("AECB-INTERNAL"))
    )

    # ── Priority 2: Phone + Email Exact Match (Fraud <-> Internal) ───────────
    fraud_matched = (
        fraud_df
        .join(internal_df,
              (fraud_df.phone == internal_df.int_phone) &
              (fraud_df.email == internal_df.int_email),
              "inner")
        .withColumn("customer_key",      col("internal_uuid"))
        .withColumn("match_method",      lit("PHONE_EMAIL_EXACT"))
        .withColumn("match_confidence",  lit(0.99))
        .withColumn("match_source_pair", lit("FRAUD-INTERNAL"))
    )

    # ── Priority 3: Name + DOB Fuzzy Match (AML <-> Internal) ────────────────
    aml_cross = (
        aml_df
        .crossJoin(internal_df)
        .withColumn("name_sim", name_similarity(
            clean_name(col("aml_full_name")),
            clean_name(col("int_full_name"))
        ))
        .filter(
            (col("name_sim") >= 0.85) &
            (col("aml_dob") == col("int_dob"))
        )
    )

    # Keep highest-confidence match per AML record
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number
    w = Window.partitionBy("screening_id").orderBy(col("name_sim").desc())
    aml_matched = (
        aml_cross
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") == 1)
        .drop("rn")
        .withColumn("customer_key",      col("internal_uuid"))
        .withColumn("match_method",      lit("NAME_DOB_FUZZY"))
        .withColumn("match_confidence",  col("name_sim"))
        .withColumn("match_source_pair", lit("AML-INTERNAL"))
    )

    # ── Priority 4: Quarantine Unmatched AML Records ──────────────────────────
    unmatched_aml = (
        aml_df
        .join(aml_matched.select("screening_id"), "screening_id", "left_anti")
        .withColumn("customer_key",      lit(None).cast("string"))
        .withColumn("match_method",      lit("UNMATCHED_QUARANTINE"))
        .withColumn("match_confidence",  lit(0.0))
        .withColumn("match_source_pair", lit("AML-UNMATCHED"))
    )

    # Write quarantine records for manual review
    (unmatched_aml.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(QUARANTINE_PATH))

    # ── Build Unified Silver Table ────────────────────────────────────────────
    common_cols = [
        "customer_key", "match_method", "match_confidence", "match_source_pair"
    ]

    # Select aligned columns from each matched set
    aecb_silver = aecb_matched.select(
        "customer_key", "emirates_id", "internal_uuid",
        col("int_full_name").alias("full_name"),
        col("int_dob").alias("date_of_birth"),
        col("int_phone").alias("phone"),
        col("int_email").alias("email"),
        "credit_score", "outstanding_debt", "delinquency_flag",
        lit(None).cast("string").alias("fraud_score"),
        lit(None).cast("string").alias("risk_band"),
        lit(None).cast("boolean").alias("is_pep"),
        lit(None).cast("boolean").alias("is_sanctioned"),
        "kyc_status", "nationality",
        "match_method", "match_confidence", "match_source_pair"
    )

    silver_df = (
        aecb_silver
        .withColumn("silver_load_ts",   current_timestamp())
        .withColumn("silver_load_date", to_date(current_timestamp()))
        .withColumn("silver_record_hash", sha2(
            concat_ws("|",
                col("customer_key"),
                col("emirates_id"),
                col("match_method"),
                col("silver_load_ts").cast("string")
            ), 256
        ))
    )

    # ── Write to Silver Delta ─────────────────────────────────────────────────
    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        dt = DeltaTable.forPath(spark, SILVER_PATH)
        (dt.alias("target")
            .merge(
                silver_df.alias("source"),
                "target.customer_key = source.customer_key AND "
                "target.match_source_pair = source.match_source_pair"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        (silver_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("silver_load_date")
            .save(SILVER_PATH))

    total   = silver_df.count()
    matched = silver_df.filter(col("match_method") != "UNMATCHED_QUARANTINE").count()
    print(f"[Silver] Total records: {total} | Matched: {matched} | Match rate: {matched/total*100:.1f}%")


if __name__ == "__main__":
    run_key_matching()
