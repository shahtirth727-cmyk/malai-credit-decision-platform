"""
airflow_dag.py
---------------
Airflow DAG orchestrating all Mal.ai credit decision data pipelines.
Covers Bronze ingestion, Silver key matching, Gold mart refresh,
DQ scorecard, and alert notifications.

Schedule : Daily at 02:00 UTC (after AECB SFTP batch delivery)
Author   : Tirth Shah
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.models import Variable

# ── Default Args ──────────────────────────────────────────────────────────────
default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "start_date":       datetime(2026, 6, 1),
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": True,
    "email":            ["tirthshah93@gmail.com"],
}

DATABRICKS_CONN_ID = "databricks_default"
CLUSTER_CONFIG = {
    "spark_version":   "13.3.x-scala2.12",
    "node_type_id":    "i3.xlarge",
    "num_workers":     4,
    "aws_attributes":  {"availability": "ON_DEMAND", "zone_id": "me-south-1a"},
}


# ── Helper: Databricks task config ───────────────────────────────────────────
def databricks_task(script_path: str, task_key: str) -> dict:
    return {
        "existing_cluster_id": Variable.get("databricks_cluster_id", default_var=""),
        "spark_python_task":   {
            "python_file": f"dbfs:/FileStore/mal-credit/{script_path}",
        },
    }


# ── Slack notification helpers ────────────────────────────────────────────────
def notify_success(context):
    task_id = context["task_instance"].task_id
    return SlackWebhookOperator(
        task_id="slack_success",
        http_conn_id="slack_default",
        message=f"✅ *Mal.ai Pipeline* | `{task_id}` completed successfully | {datetime.now().strftime('%Y-%m-%d %H:%M')}",
    ).execute(context)


def notify_failure(context):
    task_id  = context["task_instance"].task_id
    log_url  = context["task_instance"].log_url
    return SlackWebhookOperator(
        task_id="slack_failure",
        http_conn_id="slack_default",
        message=f"🔴 *Mal.ai Pipeline FAILURE* | `{task_id}` failed\n<{log_url}|View Logs>",
    ).execute(context)


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id              = "malai_credit_decision_pipeline",
    default_args        = default_args,
    description         = "Mal.ai Credit Decision Data Platform — End-to-End Pipeline",
    schedule_interval   = "0 2 * * *",    # Daily at 02:00 UTC
    catchup             = False,
    max_active_runs     = 1,
    tags                = ["malai", "credit", "bronze", "silver", "gold"],
) as dag:

    # ── Start ─────────────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Bronze Layer: Parallel Ingestion ──────────────────────────────────────
    bronze_aecb = DatabricksSubmitRunOperator(
        task_id           = "bronze_aecb_ingestion",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("bronze/bronze_aecb_ingestion.py", "bronze_aecb"),
        on_failure_callback= notify_failure,
    )

    bronze_fraud = DatabricksSubmitRunOperator(
        task_id           = "bronze_fraud_api_ingestion",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("bronze/bronze_fraud_api_ingestion.py", "bronze_fraud"),
        on_failure_callback= notify_failure,
    )

    bronze_aml = DatabricksSubmitRunOperator(
        task_id           = "bronze_aml_webhook_ingestion",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("bronze/bronze_aml_webhook_ingestion.py", "bronze_aml"),
        on_failure_callback= notify_failure,
    )

    bronze_internal = DatabricksSubmitRunOperator(
        task_id           = "bronze_internal_cdc",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("bronze/bronze_internal_cdc.py", "bronze_internal"),
        on_failure_callback= notify_failure,
    )

    # ── Bronze Complete Gate ──────────────────────────────────────────────────
    bronze_complete = EmptyOperator(
        task_id="bronze_complete",
        trigger_rule="all_success",
    )

    # ── Silver: Key Matching ──────────────────────────────────────────────────
    silver_key_matching = DatabricksSubmitRunOperator(
        task_id           = "silver_key_matching",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("silver/silver_key_matching.py", "silver_matching"),
        on_failure_callback= notify_failure,
    )

    # ── Data Quality Checks ───────────────────────────────────────────────────
    dq_checks = DatabricksSubmitRunOperator(
        task_id           = "dq_checks",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("data_quality/dq_rules.py", "dq_rules"),
        on_failure_callback= notify_failure,
    )

    # ── Branch: Gate Gold on DQ pass ─────────────────────────────────────────
    def check_dq_status(**context):
        """Branch based on DQ scorecard status — skip Gold if RED."""
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
        status = spark.sql(
            "SELECT dq_status FROM gold.dq_scorecard WHERE report_date = CURRENT_DATE LIMIT 1"
        ).collect()
        if status and status[0]["dq_status"] == "RED":
            return "dq_failed_alert"
        return "gold_mart_refresh"

    branch_dq = BranchPythonOperator(
        task_id         = "branch_on_dq_status",
        python_callable = check_dq_status,
    )

    dq_failed_alert = SlackWebhookOperator(
        task_id      = "dq_failed_alert",
        http_conn_id = "slack_default",
        message      = "🔴 *Mal.ai DQ CRITICAL* | Gold mart refresh SKIPPED — DQ status RED. Review gold.dq_scorecard immediately.",
    )

    # ── Gold Layer Refresh ────────────────────────────────────────────────────
    gold_mart_refresh = DatabricksSubmitRunOperator(
        task_id           = "gold_mart_refresh",
        databricks_conn_id= DATABRICKS_CONN_ID,
        json              = databricks_task("gold/portfolio_monitoring_mart.sql", "gold_mart"),
        on_failure_callback= notify_failure,
    )

    # ── Pipeline Success Notification ────────────────────────────────────────
    pipeline_success = SlackWebhookOperator(
        task_id      = "pipeline_success_notification",
        http_conn_id = "slack_default",
        message      = f"✅ *Mal.ai Credit Pipeline Complete* | All Bronze → Silver → Gold layers refreshed successfully | {datetime.now().strftime('%Y-%m-%d')}",
        trigger_rule = "all_success",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # ── DAG Dependencies ──────────────────────────────────────────────────────
    start >> [bronze_aecb, bronze_fraud, bronze_aml, bronze_internal] >> bronze_complete
    bronze_complete >> silver_key_matching >> dq_checks >> branch_dq
    branch_dq >> [gold_mart_refresh, dq_failed_alert]
    gold_mart_refresh >> pipeline_success >> end
    dq_failed_alert >> end
