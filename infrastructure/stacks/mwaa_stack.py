"""CDK Stack for Amazon Managed Workflows for Apache Airflow (MWAA)."""
from __future__ import annotations

import aws_cdk as cdk
from aws_cdk import (
    aws_ec2 as ec2,
    aws_iam as iam,
    aws_mwaa as mwaa,
    aws_s3 as s3,
    aws_s3_deployment as s3_deploy,
)
from constructs import Construct


class MwaaStack(cdk.Stack):
    """Provisions MWAA environment with supporting VPC and S3 infrastructure."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── VPC ───────────────────────────────────────────────────────────────
        self.vpc = ec2.Vpc(
            self,
            "MwaaVpc",
            ip_addresses=ec2.IpAddresses.cidr("10.0.0.0/16"),
            max_azs=2,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Private",
                    subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
                    cidr_mask=24,
                ),
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                ),
            ],
            nat_gateways=1,
        )

        # ── Security Group ─────────────────────────────────────────────────────
        self.mwaa_sg = ec2.SecurityGroup(
            self,
            "MwaaSg",
            vpc=self.vpc,
            description="Security group for MWAA environment",
            allow_all_outbound=True,
        )
        # MWAA workers communicate with each other
        self.mwaa_sg.add_ingress_rule(
            peer=self.mwaa_sg,
            connection=ec2.Port.all_traffic(),
            description="Allow internal MWAA traffic",
        )

        # ── DAG S3 Bucket ──────────────────────────────────────────────────────
        self.dag_bucket = s3.Bucket(
            self,
            "DagBucket",
            bucket_name=f"mwaa-dags-{self.account}-{self.region}",
            versioned=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    noncurrent_version_expiration=cdk.Duration.days(30),
                )
            ],
        )

        # Upload DAGs to the bucket (placeholder path prefix)
        s3_deploy.BucketDeployment(
            self,
            "DeployDags",
            sources=[s3_deploy.Source.asset("./dags")],
            destination_bucket=self.dag_bucket,
            destination_key_prefix="dags/",
        )

        # ── IAM Execution Role ─────────────────────────────────────────────────
        self.mwaa_role = iam.Role(
            self,
            "MwaaExecutionRole",
            assumed_by=iam.CompositePrincipal(
                iam.ServicePrincipal("airflow.amazonaws.com"),
                iam.ServicePrincipal("airflow-env.amazonaws.com"),
            ),
            description="Execution role for MWAA environment",
        )

        # S3 access for DAGs and logs
        self.dag_bucket.grant_read_write(self.mwaa_role)

        # Glue access for GlueJobOperator
        self.mwaa_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "glue:StartJobRun",
                    "glue:GetJobRun",
                    "glue:GetJobRuns",
                    "glue:BatchStopJobRun",
                ],
                resources=["*"],
            )
        )

        # SQS access for SqsSensor
        self.mwaa_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:GetQueueAttributes",
                    "sqs:GetQueueUrl",
                ],
                resources=["*"],
            )
        )

        # Redshift access for RedshiftSQLOperator
        self.mwaa_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "redshift-data:ExecuteStatement",
                    "redshift-data:GetStatementResult",
                    "redshift-data:DescribeStatement",
                    "redshift-serverless:GetWorkgroup",
                    "redshift-serverless:GetNamespace",
                ],
                resources=["*"],
            )
        )

        # CloudWatch logs
        self.mwaa_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                    "logs:GetLogEvents",
                    "logs:GetLogRecord",
                    "logs:GetLogDelivery",
                    "logs:ListLogDeliveries",
                ],
                resources=["*"],
            )
        )

        # Secrets Manager for Airflow connections
        self.mwaa_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "secretsmanager:GetSecretValue",
                    "secretsmanager:DescribeSecret",
                ],
                resources=[f"arn:aws:secretsmanager:{self.region}:{self.account}:secret:airflow/*"],
            )
        )

        # ── MWAA Environment ───────────────────────────────────────────────────
        private_subnet_ids = [
            subnet.subnet_id for subnet in self.vpc.private_subnets
        ]

        self.mwaa_environment = mwaa.CfnEnvironment(
            self,
            "MwaaEnvironment",
            name="etl-orchestration-env",
            airflow_version="2.9.2",
            environment_class="mw1.small",
            max_workers=5,
            min_workers=1,
            schedulers=2,
            dag_s3_path="dags/",
            source_bucket_arn=self.dag_bucket.bucket_arn,
            execution_role_arn=self.mwaa_role.role_arn,
            webserver_access_mode="PUBLIC_ONLY",
            network_configuration=mwaa.CfnEnvironment.NetworkConfigurationProperty(
                security_group_ids=[self.mwaa_sg.security_group_id],
                subnet_ids=private_subnet_ids,
            ),
            logging_configuration=mwaa.CfnEnvironment.LoggingConfigurationProperty(
                dag_processing_logs=mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(
                    enabled=True,
                    log_level="INFO",
                ),
                scheduler_logs=mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(
                    enabled=True,
                    log_level="INFO",
                ),
                task_logs=mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(
                    enabled=True,
                    log_level="INFO",
                ),
                webserver_logs=mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(
                    enabled=True,
                    log_level="WARNING",
                ),
                worker_logs=mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(
                    enabled=True,
                    log_level="INFO",
                ),
            ),
            airflow_configuration_options={
                "core.default_timezone": "UTC",
                "core.dag_concurrency": "16",
                "core.max_active_runs_per_dag": "3",
                "scheduler.dag_dir_list_interval": "30",
                "webserver.expose_config": "False",
                "secrets.backend": "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend",
                "secrets.backend_kwargs": f'{{"connections_prefix": "airflow/connections", "variables_prefix": "airflow/variables", "region_name": "{self.region}"}}',
            },
            requirements_s3_path="requirements.txt",
        )

        # ── Outputs ────────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "MwaaWebserverUrl", value=self.mwaa_environment.attr_webserver_url)
        cdk.CfnOutput(self, "DagBucketName", value=self.dag_bucket.bucket_name)
        cdk.CfnOutput(self, "MwaaRoleArn", value=self.mwaa_role.role_arn)
        cdk.CfnOutput(self, "VpcId", value=self.vpc.vpc_id)
