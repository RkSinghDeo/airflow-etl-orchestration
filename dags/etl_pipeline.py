"""
ETL Pipeline DAG — orchestrates the full S3 → Glue → Validate → Redshift flow.

Schedule: daily at midnight UTC
Catches up: False
"""
from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator
from airflow.providers.amazon.aws.sensors.sqs import SqsSensor

logger = logging.getLogger(__name__)

# ── Constants ────────────────────────────────────────────────────────────────
SQS_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/{{ var.value.AWS_ACCOUNT_ID }}/pipeline-trigger-queue"
GLUE_JOB_NAME = "transform-job"
REDSHIFT_CONN_ID = "redshift_default"
REDSHIFT_CLUSTER_IDENTIFIER = "analytics-workgroup"
S3_SILVER_PATH = "s3://{{ var.value.SILVER_BUCKET }}/silver/"
REDSHIFT_TABLE = "analytics.public.orders_fact"

COPY_SQL = f"""
COPY {REDSHIFT_TABLE}
FROM '{S3_SILVER_PATH}'
IAM_ROLE '{{{{ var.value.REDSHIFT_IAM_ROLE }}}}'
FORMAT AS PARQUET
SERIALIZETOJSON
;
"""

ANALYZE_SQL = f"ANALYZE {REDSHIFT_TABLE};"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


# ── Callable Functions ───────────────────────────────────────────────────────

def validate_data(**context) -> dict:
    """
    Invoke the Lambda data validator and surface results to XCom.

    Raises AirflowException if validation fails so the DAG retries.
    """
    import boto3
    from airflow.exceptions import AirflowException

    lambda_client = boto3.client("lambda", region_name="us-east-1")
    execution_date = context["ds"]  # YYYY-MM-DD

    payload = {"execution_date": execution_date, "silver_prefix": f"silver/{execution_date}/"}

    import json

    response = lambda_client.invoke(
        FunctionName="etl-data-validator",
        InvocationType="RequestResponse",
        Payload=json.dumps(payload),
    )
    result = json.loads(response["Payload"].read())

    logger.info("Validator result: %s", result)

    if not result.get("valid", False):
        issues = result.get("issues", [])
        raise AirflowException(f"Data validation failed: {issues}")

    # Push record count to XCom for downstream tasks
    context["task_instance"].xcom_push(key="record_count", value=result.get("record_count", 0))
    return result


def notify_success(**context) -> None:
    """Log completion metrics and publish a success notification."""
    ti = context["task_instance"]
    record_count = ti.xcom_pull(task_ids="validate_data", key="record_count") or 0
    execution_date = context["ds"]

    logger.info(
        "ETL pipeline completed successfully. "
        "execution_date=%s  records_loaded=%d",
        execution_date,
        record_count,
    )

    # Publish custom CloudWatch metric
    import boto3

    cw = boto3.client("cloudwatch", region_name="us-east-1")
    cw.put_metric_data(
        Namespace="ETLPipeline/Throughput",
        MetricData=[
            {
                "MetricName": "RecordsLoaded",
                "Dimensions": [{"Name": "DAG", "Value": "etl_pipeline"}],
                "Value": record_count,
                "Unit": "Count",
            }
        ],
    )
    logger.info("Published RecordsLoaded metric: %d", record_count)


# ── DAG Definition ───────────────────────────────────────────────────────────
with DAG(
    dag_id="etl_pipeline",
    description="Daily ETL: S3 raw → Glue transform → Lambda validate → Redshift load",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["etl", "glue", "redshift", "data-engineering"],
    doc_md=__doc__,
) as dag:

    # 1. Wait for new data signal from S3 → SQS
    wait_for_data = SqsSensor(
        task_id="wait_for_data",
        sqs_queue=SQS_QUEUE_URL,
        aws_conn_id="aws_default",
        max_messages=10,
        wait_time_seconds=20,
        timeout=3600,
        poke_interval=60,
        mode="reschedule",  # frees a worker slot while waiting
        delete_message_on_reception=True,
    )

    # 2. Run Glue PySpark transform
    run_glue_transform = GlueJobOperator(
        task_id="run_glue_transform",
        job_name=GLUE_JOB_NAME,
        aws_conn_id="aws_default",
        wait_for_completion=True,
        script_args={
            "--EXECUTION_DATE": "{{ ds }}",
            "--RAW_PREFIX": "raw/{{ ds }}/",
            "--SILVER_PREFIX": "silver/{{ ds }}/",
        },
        retry_limit=2,
        num_of_dpus=5,
    )

    # 3. Validate data quality via Lambda
    validate_data_task = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    # 4. COPY validated Parquet into Redshift
    load_to_redshift = RedshiftSQLOperator(
        task_id="load_to_redshift",
        redshift_conn_id=REDSHIFT_CONN_ID,
        sql=[COPY_SQL, ANALYZE_SQL],
    )

    # 5. Log success and publish metrics
    notify_success_task = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        trigger_rule="all_success",
    )

    # ── Dependencies ─────────────────────────────────────────────────────────
    (
        wait_for_data
        >> run_glue_transform
        >> validate_data_task
        >> load_to_redshift
        >> notify_success_task
    )
