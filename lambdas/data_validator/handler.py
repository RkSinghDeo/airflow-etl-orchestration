"""
Lambda Data Validator
======================
Validates the latest processed Parquet file from the S3 silver prefix.

Checks:
  1. At least one Parquet file exists in the target prefix
  2. Row count > 0
  3. No nulls in required key columns
  4. Amount values are non-negative

Publishes pass/fail metric to CloudWatch custom namespace ETLPipeline/DataQuality.
Returns:
  {
    "valid": bool,
    "record_count": int,
    "null_rates": {col: rate},
    "issues": [str]
  }
"""
from __future__ import annotations

import io
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ── Configuration (from environment variables) ──────────────────────────────
SILVER_BUCKET = os.environ["SILVER_BUCKET"]
CW_NAMESPACE = os.environ.get("CW_NAMESPACE", "ETLPipeline/DataQuality")
REQUIRED_COLUMNS_ENV = os.environ.get(
    "REQUIRED_COLUMNS", "order_id,customer_id,event_type,amount"
)
REQUIRED_COLUMNS = [c.strip() for c in REQUIRED_COLUMNS_ENV.split(",")]

s3 = boto3.client("s3")
cw = boto3.client("cloudwatch", region_name=os.environ.get("AWS_REGION", "us-east-1"))


def list_silver_files(bucket: str, prefix: str) -> list[str]:
    """Return all Parquet object keys under the given S3 prefix."""
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet") or obj["Key"].endswith(".snappy.parquet"):
                keys.append(obj["Key"])
    return keys


def read_parquet_from_s3(bucket: str, key: str):
    """Read a Parquet file from S3 and return a PyArrow Table."""
    response = s3.get_object(Bucket=bucket, Key=key)
    buf = io.BytesIO(response["Body"].read())
    return pq.read_table(buf)


def compute_null_rates(table) -> dict[str, float]:
    """Compute null rate per column (0.0 – 1.0)."""
    total = table.num_rows
    if total == 0:
        return {col: 1.0 for col in table.schema.names}
    rates = {}
    for col in table.schema.names:
        null_count = table.column(col).null_count
        rates[col] = round(null_count / total, 6)
    return rates


def publish_metrics(valid: bool, record_count: int, null_rates: dict[str, float]) -> None:
    """Push data quality metrics to CloudWatch."""
    metric_data = [
        {
            "MetricName": "ValidationPassed",
            "Dimensions": [{"Name": "Pipeline", "Value": "etl_pipeline"}],
            "Value": 1 if valid else 0,
            "Unit": "Count",
            "Timestamp": datetime.now(timezone.utc),
        },
        {
            "MetricName": "ValidatedRecordCount",
            "Dimensions": [{"Name": "Pipeline", "Value": "etl_pipeline"}],
            "Value": float(record_count),
            "Unit": "Count",
            "Timestamp": datetime.now(timezone.utc),
        },
    ]

    # Publish per-column null rates
    for col, rate in null_rates.items():
        metric_data.append(
            {
                "MetricName": "ColumnNullRate",
                "Dimensions": [
                    {"Name": "Pipeline", "Value": "etl_pipeline"},
                    {"Name": "Column", "Value": col},
                ],
                "Value": rate,
                "Unit": "None",
                "Timestamp": datetime.now(timezone.utc),
            }
        )

    # CloudWatch allows max 20 metrics per call
    for i in range(0, len(metric_data), 20):
        cw.put_metric_data(
            Namespace=CW_NAMESPACE,
            MetricData=metric_data[i : i + 20],
        )

    logger.info("Published %d metrics to %s", len(metric_data), CW_NAMESPACE)


def lambda_handler(event: dict[str, Any], context) -> dict[str, Any]:
    """
    Entry point.

    Expected event:
    {
      "execution_date": "YYYY-MM-DD",
      "silver_prefix": "silver/YYYY-MM-DD/"   (optional, derived from execution_date)
    }
    """
    execution_date = event.get("execution_date") or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    silver_prefix = event.get("silver_prefix") or f"silver/{execution_date}/"

    logger.info(
        "Starting validation. bucket=%s  prefix=%s  required_cols=%s",
        SILVER_BUCKET,
        silver_prefix,
        REQUIRED_COLUMNS,
    )

    issues: list[str] = []

    # ── 1. File existence check ───────────────────────────────────────────────
    keys = list_silver_files(SILVER_BUCKET, silver_prefix)
    if not keys:
        issue = f"No Parquet files found at s3://{SILVER_BUCKET}/{silver_prefix}"
        logger.error(issue)
        issues.append(issue)
        publish_metrics(valid=False, record_count=0, null_rates={})
        return {"valid": False, "record_count": 0, "null_rates": {}, "issues": issues}

    logger.info("Found %d Parquet file(s) to validate.", len(keys))

    # ── 2. Read all files ─────────────────────────────────────────────────────
    import pyarrow as pa

    tables = [read_parquet_from_s3(SILVER_BUCKET, k) for k in keys]
    table = pa.concat_tables(tables)
    record_count = table.num_rows

    logger.info("Total records: %d", record_count)

    # ── 3. Row count check ────────────────────────────────────────────────────
    if record_count == 0:
        issues.append("Record count is 0 — Glue job produced empty output.")

    # ── 4. Required column null checks ────────────────────────────────────────
    null_rates = compute_null_rates(table)
    schema_cols = {field.name for field in table.schema}

    for col in REQUIRED_COLUMNS:
        if col not in schema_cols:
            issues.append(f"Required column missing from schema: {col}")
            continue
        null_rate = null_rates.get(col, 0)
        if null_rate > 0:
            issues.append(
                f"Column '{col}' has {null_rate:.2%} null values "
                f"({int(null_rate * record_count)} rows)"
            )

    # ── 5. Business rule: amount must be non-negative ─────────────────────────
    if "amount" in schema_cols:
        amount_col = table.column("amount")
        import pyarrow.compute as pc

        neg_count = pc.sum(pc.less(amount_col, 0)).as_py() or 0
        if neg_count > 0:
            issues.append(f"amount column contains {neg_count} negative value(s)")

    valid = len(issues) == 0

    logger.info(
        "Validation result: valid=%s  record_count=%d  issues=%s",
        valid,
        record_count,
        issues,
    )

    # ── 6. Publish CloudWatch metrics ─────────────────────────────────────────
    publish_metrics(valid=valid, record_count=record_count, null_rates=null_rates)

    return {
        "valid": valid,
        "record_count": record_count,
        "null_rates": {k: round(v, 6) for k, v in null_rates.items()},
        "issues": issues,
        "execution_date": execution_date,
        "files_validated": len(keys),
    }
