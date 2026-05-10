"""CDK Stack for the ETL pipeline resources (S3, SQS, Glue, Lambda, Redshift, CloudWatch)."""
from __future__ import annotations

import aws_cdk as cdk
from aws_cdk import (
    aws_cloudwatch as cw,
    aws_glue as glue,
    aws_iam as iam,
    aws_lambda as _lambda,
    aws_redshiftserverless as redshift_serverless,
    aws_s3 as s3,
    aws_s3_notifications as s3n,
    aws_sqs as sqs,
)
from constructs import Construct


class PipelineStack(cdk.Stack):
    """Provisions the data pipeline: S3 → SQS → Glue → Lambda validator → Redshift."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── Dead Letter Queue ──────────────────────────────────────────────────
        dlq = sqs.Queue(
            self,
            "PipelineDlq",
            queue_name="pipeline-trigger-dlq",
            retention_period=cdk.Duration.days(14),
            encryption=sqs.QueueEncryption.SQS_MANAGED,
        )

        # ── Pipeline Trigger Queue ─────────────────────────────────────────────
        self.trigger_queue = sqs.Queue(
            self,
            "PipelineTriggerQueue",
            queue_name="pipeline-trigger-queue",
            visibility_timeout=cdk.Duration.seconds(3600 + 30),  # > sensor timeout
            retention_period=cdk.Duration.days(4),
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,
                queue=dlq,
            ),
        )

        # ── Raw Data S3 Bucket ─────────────────────────────────────────────────
        self.raw_bucket = s3.Bucket(
            self,
            "RawDataBucket",
            bucket_name=f"etl-raw-data-{self.account}-{self.region}",
            versioned=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="TransitionToIA",
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=cdk.Duration.days(30),
                        )
                    ],
                    noncurrent_version_expiration=cdk.Duration.days(90),
                )
            ],
        )

        # S3 → SQS notification on ObjectCreated
        self.raw_bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.SqsDestination(self.trigger_queue),
            s3.NotificationKeyFilter(prefix="raw/", suffix=".parquet"),
        )

        # ── Silver (processed) S3 Bucket ───────────────────────────────────────
        self.silver_bucket = s3.Bucket(
            self,
            "SilverDataBucket",
            bucket_name=f"etl-silver-data-{self.account}-{self.region}",
            versioned=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.RETAIN,
        )

        # ── Glue IAM Role ──────────────────────────────────────────────────────
        glue_role = iam.Role(
            self,
            "GlueJobRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole"),
            ],
        )
        self.raw_bucket.grant_read(glue_role)
        self.silver_bucket.grant_read_write(glue_role)

        glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "cloudwatch:PutMetricData",
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                ],
                resources=["*"],
            )
        )

        # Upload Glue script to silver bucket (scripts prefix)
        scripts_bucket = s3.Bucket(
            self,
            "GlueScriptsBucket",
            bucket_name=f"etl-glue-scripts-{self.account}-{self.region}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )
        scripts_bucket.grant_read(glue_role)

        # ── Glue Transform Job ─────────────────────────────────────────────────
        self.glue_job = glue.CfnJob(
            self,
            "TransformJob",
            name="transform-job",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{scripts_bucket.bucket_name}/scripts/transform.py",
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=5,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=3,
            ),
            default_arguments={
                "--job-bookmark-option": "job-bookmark-enable",
                "--enable-metrics": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": f"s3://{scripts_bucket.bucket_name}/spark-logs/",
                "--enable-glue-datacatalog": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-continuous-log-filter": "true",
                "--RAW_BUCKET": self.raw_bucket.bucket_name,
                "--SILVER_BUCKET": self.silver_bucket.bucket_name,
                "--TempDir": f"s3://{scripts_bucket.bucket_name}/tmp/",
            },
            timeout=120,
            tags={"Project": "airflow-etl-orchestration"},
        )

        # ── Lambda IAM Role ────────────────────────────────────────────────────
        lambda_role = iam.Role(
            self,
            "ValidatorLambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ],
        )
        self.silver_bucket.grant_read(lambda_role)
        lambda_role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
            )
        )

        # ── Lambda Data Validator ──────────────────────────────────────────────
        self.validator_fn = _lambda.Function(
            self,
            "DataValidatorFunction",
            function_name="etl-data-validator",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.lambda_handler",
            code=_lambda.Code.from_asset("lambdas/data_validator"),
            role=lambda_role,
            timeout=cdk.Duration.minutes(5),
            memory_size=512,
            environment={
                "SILVER_BUCKET": self.silver_bucket.bucket_name,
                "CW_NAMESPACE": "ETLPipeline/DataQuality",
                "REQUIRED_COLUMNS": "order_id,customer_id,event_type,amount",
            },
            tracing=_lambda.Tracing.ACTIVE,
        )

        # ── Redshift Serverless ────────────────────────────────────────────────
        redshift_namespace = redshift_serverless.CfnNamespace(
            self,
            "AnalyticsNamespace",
            namespace_name="analytics-namespace",
            db_name="analytics",
            admin_username="admin",
            admin_user_password=cdk.SecretValue.secrets_manager(
                "redshift/analytics/admin-password"
            ).unsafe_unwrap(),
        )

        self.redshift_workgroup = redshift_serverless.CfnWorkgroup(
            self,
            "AnalyticsWorkgroup",
            workgroup_name="analytics-workgroup",
            namespace_name="analytics-namespace",
            base_capacity=32,
            publicly_accessible=False,
        )
        self.redshift_workgroup.add_dependency(redshift_namespace)

        # ── CloudWatch Dashboard ───────────────────────────────────────────────
        dashboard = cw.Dashboard(
            self,
            "EtlDashboard",
            dashboard_name="ETL-Pipeline-Health",
        )

        glue_duration_metric = cw.Metric(
            namespace="Glue",
            metric_name="glue.driver.aggregate.elapsedTime",
            dimensions_map={"JobName": "transform-job", "Type": "gauge"},
            statistic="Average",
            period=cdk.Duration.minutes(5),
        )

        lambda_errors_metric = cw.Metric(
            namespace="AWS/Lambda",
            metric_name="Errors",
            dimensions_map={"FunctionName": "etl-data-validator"},
            statistic="Sum",
            period=cdk.Duration.minutes(5),
        )

        sqs_visible_metric = cw.Metric(
            namespace="AWS/SQS",
            metric_name="ApproximateNumberOfMessagesVisible",
            dimensions_map={"QueueName": "pipeline-trigger-queue"},
            statistic="Maximum",
            period=cdk.Duration.minutes(1),
        )

        dashboard.add_widgets(
            cw.GraphWidget(
                title="Glue Job Duration (ms)",
                left=[glue_duration_metric],
                width=8,
            ),
            cw.GraphWidget(
                title="Lambda Validator Errors",
                left=[lambda_errors_metric],
                width=8,
            ),
            cw.GraphWidget(
                title="SQS Queue Depth",
                left=[sqs_visible_metric],
                width=8,
            ),
        )

        # CloudWatch Alarms
        cw.Alarm(
            self,
            "LambdaErrorAlarm",
            alarm_name="etl-validator-errors",
            metric=lambda_errors_metric,
            threshold=5,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="Lambda validator errors exceed threshold",
        )

        cw.Alarm(
            self,
            "SqsBacklogAlarm",
            alarm_name="etl-sqs-backlog",
            metric=sqs_visible_metric,
            threshold=100,
            evaluation_periods=3,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="SQS queue depth indicates processing backlog",
        )

        # ── Outputs ────────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "RawBucketName", value=self.raw_bucket.bucket_name)
        cdk.CfnOutput(self, "SilverBucketName", value=self.silver_bucket.bucket_name)
        cdk.CfnOutput(self, "TriggerQueueUrl", value=self.trigger_queue.queue_url)
        cdk.CfnOutput(self, "ValidatorFunctionArn", value=self.validator_fn.function_arn)
        cdk.CfnOutput(self, "RedshiftWorkgroupName", value="analytics-workgroup")
