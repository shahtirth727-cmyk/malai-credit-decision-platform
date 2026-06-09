"""
decision_snapshot.py
---------------------
Captures an immutable, tamper-evident snapshot of all input data at
the exact moment of a credit decision. Supports UAE Central Bank audit
requirements with SHA-256 hashing and append-only Delta storage.

Target  : s3://mal-data/gold/delta/decision_audit/
Author  : Tirth Shah
"""

import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp
from delta.tables import DeltaTable

# ── Spark Session ─────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("decision_snapshot") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

GOLD_AUDIT_PATH = "s3://mal-data/gold/delta/decision_audit/"
SILVER_PATH     = "s3://mal-data/silver/delta/unified_customer/"


# ── Helper: Fetch latest Silver record ───────────────────────────────────────
def get_latest_silver_record(customer_key: str) -> dict:
    """Fetch the most recent unified customer record from Silver."""
    df = (
        spark.read.format("delta").load(SILVER_PATH)
        .filter(col("customer_key") == customer_key)
        .orderBy(col("silver_load_ts").desc())
        .limit(1)
    )
    rows = df.collect()
    if not rows:
        return {}
    return rows[0].asDict()


# ── Decision Snapshot Capture ─────────────────────────────────────────────────
def capture_decision_snapshot(
    customer_key: str,
    product_type: str,
    decision_outcome: str,
    model_version: str,
    decision_rationale: Optional[str] = None,
    created_by: str = "credit-engine"
) -> str:
    """
    Capture an immutable snapshot of all decision inputs.

    Args:
        customer_key:       Unified customer UUID from Silver
        product_type:       personal_finance | bnpl | credit_card_alt
        decision_outcome:   APPROVED | DECLINED | REFERRED | ERROR
        model_version:      Decision engine version string
        decision_rationale: Optional human-readable reason
        created_by:         Service or user triggering decision

    Returns:
        decision_id (UUID) — unique identifier for this decision
    """
    decision_id = str(uuid.uuid4())
    decision_ts = datetime.now(timezone.utc).isoformat()

    # Fetch current Silver record (point-in-time)
    silver_record = get_latest_silver_record(customer_key)

    # Build structured snapshot per source
    aecb_snapshot = {
        "credit_score":       silver_record.get("credit_score"),
        "outstanding_debt":   silver_record.get("outstanding_debt"),
        "delinquency_flag":   silver_record.get("delinquency_flag"),
        "silver_record_hash": silver_record.get("silver_record_hash"),
    }

    fraud_snapshot = {
        "fraud_score":        silver_record.get("fraud_score"),
        "risk_band":          silver_record.get("risk_band"),
    }

    aml_snapshot = {
        "is_pep":             silver_record.get("is_pep"),
        "is_sanctioned":      silver_record.get("is_sanctioned"),
        "aml_risk_score":     silver_record.get("aml_risk_score"),
    }

    internal_snapshot = {
        "internal_uuid":      silver_record.get("internal_uuid"),
        "kyc_status":         silver_record.get("kyc_status"),
        "nationality":        silver_record.get("nationality"),
        "match_method":       silver_record.get("match_method"),
        "match_confidence":   silver_record.get("match_confidence"),
    }

    # Build payload dict for hashing
    payload = {
        "decision_id":       decision_id,
        "customer_key":      customer_key,
        "product_type":      product_type,
        "decision_ts":       decision_ts,
        "decision_outcome":  decision_outcome,
        "model_version":     model_version,
        "aecb_snapshot":     aecb_snapshot,
        "fraud_snapshot":    fraud_snapshot,
        "aml_snapshot":      aml_snapshot,
        "internal_snapshot": internal_snapshot,
    }

    # Compute SHA-256 tamper-evident hash
    payload_hash = hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()

    # Build Spark DataFrame row
    snapshot_row = spark.createDataFrame([{
        "decision_id":           decision_id,
        "customer_key":          customer_key,
        "product_type":          product_type,
        "decision_ts":           decision_ts,
        "decision_outcome":      decision_outcome,
        "model_version":         model_version,
        "decision_rationale":    decision_rationale or "",
        "aecb_snapshot":         json.dumps(aecb_snapshot),
        "fraud_snapshot":        json.dumps(fraud_snapshot),
        "aml_snapshot":          json.dumps(aml_snapshot),
        "internal_snapshot":     json.dumps(internal_snapshot),
        "payload_hash":          payload_hash,
        "created_by":            created_by,
        "is_deleted":            False,          # soft-delete only, never physical delete
        "snapshot_ts":           decision_ts,
    }])

    # Append-only write — enforced at Delta level
    (snapshot_row.write
        .format("delta")
        .mode("append")
        .option("delta.appendOnly", "true")   # Immutability enforced at storage
        .save(GOLD_AUDIT_PATH))

    print(f"[Decision Snapshot] decision_id={decision_id} | outcome={decision_outcome} | hash={payload_hash[:16]}...")
    return decision_id


# ── Verify Snapshot Integrity ─────────────────────────────────────────────────
def verify_snapshot_integrity(decision_id: str) -> bool:
    """
    Recompute SHA-256 hash for a stored decision and compare to stored hash.
    Returns True if snapshot has not been tampered with.
    """
    df = (
        spark.read.format("delta").load(GOLD_AUDIT_PATH)
        .filter(col("decision_id") == decision_id)
        .limit(1)
    )
    rows = df.collect()
    if not rows:
        print(f"[Integrity] decision_id={decision_id} NOT FOUND")
        return False

    row = rows[0].asDict()
    stored_hash = row.pop("payload_hash", None)
    row.pop("snapshot_ts", None)
    row.pop("is_deleted", None)
    row.pop("created_by", None)
    row.pop("decision_rationale", None)

    recomputed = hashlib.sha256(
        json.dumps(row, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()

    is_valid = (recomputed == stored_hash)
    status   = "✅ VALID" if is_valid else "❌ TAMPERED"
    print(f"[Integrity] decision_id={decision_id} → {status}")
    return is_valid


if __name__ == "__main__":
    # Example usage
    did = capture_decision_snapshot(
        customer_key      = "cust-uuid-001",
        product_type      = "bnpl",
        decision_outcome  = "APPROVED",
        model_version     = "v1.2.0",
        decision_rationale= "Credit score above threshold, no AML flags",
        created_by        = "credit-engine-service"
    )
    verify_snapshot_integrity(did)
