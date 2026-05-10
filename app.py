#!/usr/bin/env python3
"""CDK App entry point for the Airflow ETL Orchestration platform."""
import aws_cdk as cdk

from infrastructure.stacks.mwaa_stack import MwaaStack
from infrastructure.stacks.pipeline_stack import PipelineStack

app = cdk.App()

env = cdk.Environment(
    account=app.node.try_get_context("account"),
    region=app.node.try_get_context("region") or "us-east-1",
)

mwaa_stack = MwaaStack(app, "MwaaStack", env=env)
pipeline_stack = PipelineStack(app, "PipelineStack", env=env)

# Pipeline stack depends on MWAA stack outputs
pipeline_stack.add_dependency(mwaa_stack)

cdk.Tags.of(app).add("Project", "airflow-etl-orchestration")
cdk.Tags.of(app).add("Owner", "data-engineering")
cdk.Tags.of(app).add("Environment", app.node.try_get_context("environment") or "dev")

app.synth()
