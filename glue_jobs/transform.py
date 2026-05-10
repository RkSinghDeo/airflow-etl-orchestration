"""
Glue 4.0 PySpark ETL Transform Job
===================================
Reads raw Parquet from S3, validates schema, casts types, enriches with
metadata, and writes processed Parquet to the silver S3 prefix.

Job parameters (passed via --job-args or Glue default arguments):
  --RAW_BUCKET       Source S3 bucket name
  --SILVER_BUCKET    Destination S3 bucket name
  --EXECUTION_DATE   Date partition (YYYY-MM-DD)
  --RAW_PREFIX       Source key prefix  (default: raw/<date>/)
  --SILVER_PREFIX    Destination prefix (default: silver/<date>/)
  --JOB_NAME         Glue job name (injected automatically)
"""
from __future__ import annotations

import logging
import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ── Logging ──────────────────────────────────────────────────────────────────
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# ── Required schema ───────────────────────────────────────────────────────────
REQUIRED_COLUMNS = ["order_id", "customer_id", "event_type", "amount", "event_timestamp"]

EXPECTED_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), nullable=False),
        T.StructField("customer_id", T.StringType(), nullable=False),
        T.StructField("event_type", T.StringType(), nullable=True),
        T.StructField("amount", T.DoubleType(), nullable=True),
        T.StructField("currency", T.StringType(), nullable=True),
        T.StructField("event_timestamp", T.StringType(), nullable=True),
        T.StructField("metadata", T.StringType(), nullable=True),
    ]
)


def validate_schema(df: DataFrame, required_cols: list[str]) -> DataFrame:
    """
    Drop rows where any required column is null.
    Logs the count of dropped records.
    """
    before_count = df.count()
    clean_df = df.dropna(subset=required_cols)
    after_count = clean_df.count()
    dropped = before_count - after_count

    if dropped > 0:
        logger.warning(
            "Schema validation: dropped %d rows with nulls in required columns "
            "(%.2f%% of input). required_cols=%s",
            dropped,
            (dropped / before_count * 100) if before_count else 0,
            required_cols,
        )
    else:
        logger.info("Schema validation: all %d rows passed null checks.", before_count)

    return clean_df


def cast_types(df: DataFrame) -> DataFrame:
    """
    Apply canonical type conversions:
    - amount → DoubleType (safe cast, nullify unparseable values)
    - event_timestamp → TimestampType
    - order_id, customer_id → StringType (trim whitespace)
    """
    df = (
        df.withColumn("amount", F.col("amount").cast(T.DoubleType()))
          .withColumn(
              "event_timestamp",
              F.to_timestamp(F.col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss[.SSS]'Z'"),
          )
          .withColumn("order_id", F.trim(F.col("order_id")))
          .withColumn("customer_id", F.trim(F.col("customer_id")))
          .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
          .withColumn("currency", F.upper(F.coalesce(F.col("currency"), F.lit("USD"))))
    )
    return df


def add_derived_columns(df: DataFrame, execution_date: str) -> DataFrame:
    """
    Add ETL metadata columns for lineage and partitioning.
    """
    processed_at = datetime.now(timezone.utc).isoformat()
    df = (
        df.withColumn("_processed_at", F.lit(processed_at).cast(T.TimestampType()))
          .withColumn("_execution_date", F.lit(execution_date))
          .withColumn("event_date", F.to_date(F.col("event_timestamp")))
          .withColumn(
              "amount_usd",
              F.when(F.col("currency") == "USD", F.col("amount"))
               .otherwise(F.col("amount")),  # currency conversion would hook in here
          )
    )
    return df


def deduplicate(df: DataFrame) -> DataFrame:
    """Deduplicate on order_id, keeping the most recently processed record."""
    window = (
        __import__("pyspark.sql.window", fromlist=["Window"])
        .Window.partitionBy("order_id")
        .orderBy(F.col("event_timestamp").desc())
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )


def main() -> None:
    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "RAW_BUCKET",
            "SILVER_BUCKET",
            "EXECUTION_DATE",
        ],
    )

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    raw_bucket = args["RAW_BUCKET"]
    silver_bucket = args["SILVER_BUCKET"]
    execution_date = args["EXECUTION_DATE"]
    raw_prefix = args.get("RAW_PREFIX", f"raw/{execution_date}/")
    silver_prefix = args.get("SILVER_PREFIX", f"silver/{execution_date}/")

    raw_path = f"s3://{raw_bucket}/{raw_prefix}"
    silver_path = f"s3://{silver_bucket}/{silver_prefix}"

    logger.info("Reading raw data from: %s", raw_path)

    # ── Read with job bookmark ────────────────────────────────────────────────
    raw_df = spark.read.schema(EXPECTED_SCHEMA).parquet(raw_path)
    input_count = raw_df.count()
    logger.info("Input record count: %d", input_count)

    if input_count == 0:
        logger.warning("No input records found at %s — exiting early.", raw_path)
        job.commit()
        return

    # ── Transform pipeline ────────────────────────────────────────────────────
    clean_df = validate_schema(raw_df, REQUIRED_COLUMNS)
    typed_df = cast_types(clean_df)
    enriched_df = add_derived_columns(typed_df, execution_date)
    final_df = deduplicate(enriched_df)

    output_count = final_df.count()
    logger.info(
        "Transform complete. input=%d  output=%d  dropped=%d",
        input_count,
        output_count,
        input_count - output_count,
    )

    # ── Write Parquet partitioned by event_date ───────────────────────────────
    logger.info("Writing silver Parquet to: %s", silver_path)
    (
        final_df
        .repartition(F.col("event_date"))
        .write
        .mode("overwrite")
        .partitionBy("event_date")
        .parquet(silver_path)
    )

    # ── Emit CloudWatch metric via logger (Glue → CloudWatch integration) ─────
    # Glue continuous logs parser picks up this structured log line
    logger.info(
        '{"metric": "RecordsProcessed", "value": %d, "job": "%s", "execution_date": "%s"}',
        output_count,
        args["JOB_NAME"],
        execution_date,
    )

    job.commit()
    logger.info("Job committed successfully.")


if __name__ == "__main__":
    main()
