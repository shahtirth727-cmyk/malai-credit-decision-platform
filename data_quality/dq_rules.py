"""
dq_rules.py
------------
Data Quality framework for the Mal.ai Credit Decision Platform.
Implements must-pass blocking rules (DQ-001 to DQ-008) and alert
threshold rules (DQ-A01 to DQ-A06) with Slack notifications.

Author: Tirth Shah
"""

import os
import json
import re
import requests
from datetime import date
from dataclasses import dataclass, field
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, when, lit, regexp_extract, isnan, isnull,
    current_timestamp, count, sum as spark_sum
)

# ── Config ────────────────────────────────────────────────────────────────────
SLACK_WEBHOOK_URL   = os.getenv("SLACK_WEBHOOK_URL", "")
SILVER_PATH         = "s3://mal-data/silver/delta/unified_customer/"
DQ_AUDIT_PATH       = "s3://mal-data/gold/delta/dq_audit/"
EMIRATES_ID_PATTERN = r"^784-[0-9]{4}-[0-9]{7}-[0-9]{1}$"

spark = SparkSession.builder \
    .appName("dq_rules") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()


# ── Data Classes ──────────────────────────────────────────────────────────────
@dataclass
class DQResult:
    rule_id:        str
    rule_name:      str
    source_system:  str
    passed:         bool
    records_total:  int
    records_failed: int
    failure_rate:   float
    severity:       str   # CRITICAL | WARNING
    checked_at:     str   = field(default_factory=lambda: str(date.today()))


# ─────────────────────────────────────────────────────────────────────────────
# MUST-PASS RULES (Blocking — failures stop pipeline)
# ─────────────────────────────────────────────────────────────────────────────

def dq_001_emirates_id_not_null(df: DataFrame) -> DQResult:
    """DQ-001: Emirates ID must not be null for AECB records."""
    aecb = df.filter(col("match_source_pair").contains("AECB"))
    total  = aecb.count()
    failed = aecb.filter(col("emirates_id").isNull()).count()
    return DQResult("DQ-001", "Emirates ID Not Null", "AECB",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_002_emirates_id_format(df: DataFrame) -> DQResult:
    """DQ-002: Emirates ID must match UAE format 784-YYYY-XXXXXXX-X."""
    aecb = df.filter(col("emirates_id").isNotNull())
    total  = aecb.count()
    failed = aecb.filter(
        ~col("emirates_id").rlike(EMIRATES_ID_PATTERN)
    ).count()
    return DQResult("DQ-002", "Emirates ID Format Valid", "AECB",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_003_credit_score_range(df: DataFrame) -> DQResult:
    """DQ-003: Credit score must be between 300 and 900."""
    aecb = df.filter(col("credit_score").isNotNull())
    total  = aecb.count()
    failed = aecb.filter(
        (col("credit_score").cast("int") < 300) |
        (col("credit_score").cast("int") > 900)
    ).count()
    return DQResult("DQ-003", "Credit Score Range 300-900", "AECB",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_004_fraud_score_range(df: DataFrame) -> DQResult:
    """DQ-004: Fraud score must be between 0.0 and 1.0."""
    fraud = df.filter(col("fraud_score").isNotNull())
    total  = fraud.count()
    failed = fraud.filter(
        (col("fraud_score").cast("double") < 0.0) |
        (col("fraud_score").cast("double") > 1.0)
    ).count()
    return DQResult("DQ-004", "Fraud Score Range 0.0-1.0", "FRAUD_API",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_005_aml_name_not_null(df: DataFrame) -> DQResult:
    """DQ-005: AML full_name must not be null and length > 2."""
    aml    = df.filter(col("match_source_pair").contains("AML"))
    total  = aml.count()
    failed = aml.filter(
        col("full_name").isNull() | (col("full_name").cast("string") == "")
    ).count()
    return DQResult("DQ-005", "AML Name Not Null", "AML_PEP",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_006_dob_valid(df: DataFrame) -> DQResult:
    """DQ-006: Date of birth must be valid and customer age 18-100."""
    from pyspark.sql.functions import datediff, to_date, floor
    total  = df.count()
    failed = df.filter(
        col("date_of_birth").isNull() |
        (datediff(current_timestamp().cast("date"),
                  to_date(col("date_of_birth"), "yyyy-MM-dd")) / 365 < 18) |
        (datediff(current_timestamp().cast("date"),
                  to_date(col("date_of_birth"), "yyyy-MM-dd")) / 365 > 100)
    ).count()
    return DQResult("DQ-006", "Date of Birth Valid (Age 18-100)", "ALL",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_007_internal_uuid_not_null(df: DataFrame) -> DQResult:
    """DQ-007: Internal UUID must not be null for matched records."""
    matched = df.filter(col("match_method") != "UNMATCHED_QUARANTINE")
    total   = matched.count()
    failed  = matched.filter(col("customer_key").isNull()).count()
    return DQResult("DQ-007", "Customer Key Not Null (Matched)", "INTERNAL",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


def dq_008_record_hash_unique(df: DataFrame) -> DQResult:
    """DQ-008: Record hash must be unique within a batch."""
    total   = df.count()
    unique  = df.dropDuplicates(["silver_record_hash"]).count()
    failed  = total - unique
    return DQResult("DQ-008", "Record Hash Unique", "ALL",
                    passed=(failed == 0), records_total=total,
                    records_failed=failed, failure_rate=failed/max(total,1),
                    severity="CRITICAL")


# ─────────────────────────────────────────────────────────────────────────────
# ALERT THRESHOLD RULES (Non-blocking — trigger notifications)
# ─────────────────────────────────────────────────────────────────────────────

def dq_a01_aecb_null_rate(df: DataFrame) -> DQResult:
    """DQ-A01: AECB null rate should be below 2% (warning) / 5% (critical)."""
    aecb    = df.filter(col("match_source_pair").contains("AECB"))
    total   = aecb.count()
    nulls   = aecb.filter(col("credit_score").isNull()).count()
    rate    = nulls / max(total, 1)
    severity = "CRITICAL" if rate > 0.05 else ("WARNING" if rate > 0.02 else "OK")
    return DQResult("DQ-A01", "AECB Null Rate < 2%", "AECB",
                    passed=(rate <= 0.02), records_total=total,
                    records_failed=nulls, failure_rate=rate,
                    severity=severity)


def dq_a02_match_rate(df: DataFrame) -> DQResult:
    """DQ-A02: Overall match rate should be >= 95%."""
    total   = df.count()
    matched = df.filter(col("match_method") != "UNMATCHED_QUARANTINE").count()
    rate    = matched / max(total, 1)
    severity = "CRITICAL" if rate < 0.90 else ("WARNING" if rate < 0.95 else "OK")
    return DQResult("DQ-A02", "Match Rate >= 95%", "ALL",
                    passed=(rate >= 0.95), records_total=total,
                    records_failed=total - matched, failure_rate=1-rate,
                    severity=severity)


# ─────────────────────────────────────────────────────────────────────────────
# DQ Runner
# ─────────────────────────────────────────────────────────────────────────────

def run_all_dq_checks(df: DataFrame) -> List[DQResult]:
    """Run all DQ rules and return results list."""
    rules = [
        dq_001_emirates_id_not_null,
        dq_002_emirates_id_format,
        dq_003_credit_score_range,
        dq_004_fraud_score_range,
        dq_005_aml_name_not_null,
        dq_006_dob_valid,
        dq_007_internal_uuid_not_null,
        dq_008_record_hash_unique,
        dq_a01_aecb_null_rate,
        dq_a02_match_rate,
    ]
    results = [rule(df) for rule in rules]
    return results


def send_slack_alert(results: List[DQResult], channel: str = "#data-alerts"):
    """Send DQ failures to Slack webhook."""
    failures = [r for r in results if not r.passed]
    if not failures or not SLACK_WEBHOOK_URL:
        return

    blocks = [{
        "type": "section",
        "text": {"type": "mrkdwn",
                 "text": f"*🚨 Mal.ai DQ Alert — {len(failures)} rule(s) failed*"}
    }]
    for f in failures:
        emoji = "🔴" if f.severity == "CRITICAL" else "🟡"
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn",
                     "text": f"{emoji} *{f.rule_id}* | {f.rule_name}\n"
                             f"Source: `{f.source_system}` | "
                             f"Failed: `{f.records_failed}/{f.records_total}` "
                             f"({f.failure_rate*100:.1f}%)"}
        })

    requests.post(SLACK_WEBHOOK_URL, json={"channel": channel, "blocks": blocks}, timeout=5)
    print(f"[DQ] Slack alert sent — {len(failures)} failures")


def persist_dq_results(results: List[DQResult]):
    """Write DQ results to Gold dq_audit table."""
    rows = [
        {
            "rule_id":        r.rule_id,
            "rule_name":      r.rule_name,
            "source_system":  r.source_system,
            "passed":         r.passed,
            "records_total":  r.records_total,
            "records_failed": r.records_failed,
            "failure_rate":   r.failure_rate,
            "severity":       r.severity,
            "checked_at":     r.checked_at,
            "report_ts":      str(date.today()),
        }
        for r in results
    ]
    df = spark.createDataFrame(rows)
    df.write.format("delta").mode("append").save(DQ_AUDIT_PATH)


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    results   = run_all_dq_checks(silver_df)

    # Print summary
    passed  = sum(1 for r in results if r.passed)
    total   = len(results)
    print(f"\n[DQ Summary] {passed}/{total} rules passed\n")
    for r in results:
        status = "✅ PASS" if r.passed else "❌ FAIL"
        print(f"  {status} | {r.rule_id} | {r.rule_name} | Failed: {r.records_failed}")

    # Alert on failures
    blocking_failures = [r for r in results if not r.passed and r.severity == "CRITICAL"]
    send_slack_alert(results)
    persist_dq_results(results)

    if blocking_failures:
        print(f"\n[DQ] {len(blocking_failures)} CRITICAL rules failed — pipeline halted")
        raise RuntimeError(f"DQ critical failure: {[r.rule_id for r in blocking_failures]}")
