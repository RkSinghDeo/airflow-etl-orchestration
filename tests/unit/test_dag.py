"""
Unit tests for the etl_pipeline DAG.

Tests cover:
- DAG loads without import errors
- Correct number of tasks
- Task dependency chain is correct
"""
from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# Ensure dags/ directory is on sys.path so the DAG can be imported directly
DAG_DIR = Path(__file__).parent.parent.parent / "dags"
sys.path.insert(0, str(DAG_DIR))


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def dag():
    """Import and return the etl_pipeline DAG with AWS operators mocked."""
    # Mock the AWS provider modules that need live credentials at import time
    aws_mock_modules = {
        "airflow.providers.amazon.aws.operators.glue": MagicMock(),
        "airflow.providers.amazon.aws.operators.redshift_sql": MagicMock(),
        "airflow.providers.amazon.aws.sensors.sqs": MagicMock(),
    }

    with patch.dict(sys.modules, aws_mock_modules):
        # Also patch the Operator base classes so task registration works
        sys.modules[
            "airflow.providers.amazon.aws.operators.glue"
        ].GlueJobOperator = _make_mock_operator("GlueJobOperator")
        sys.modules[
            "airflow.providers.amazon.aws.operators.redshift_sql"
        ].RedshiftSQLOperator = _make_mock_operator("RedshiftSQLOperator")
        sys.modules[
            "airflow.providers.amazon.aws.sensors.sqs"
        ].SqsSensor = _make_mock_operator("SqsSensor")

        # Remove cached module if it exists from a previous test run
        sys.modules.pop("etl_pipeline", None)
        import etl_pipeline as dag_module

        return dag_module.dag


def _make_mock_operator(name: str):
    """Return a minimal Airflow BaseOperator subclass mock."""
    from airflow.models import BaseOperator

    return type(name, (BaseOperator,), {"execute": lambda self, context: None})


# ── Tests ─────────────────────────────────────────────────────────────────────


class TestDagLoads:
    def test_dag_loads_without_errors(self, dag):
        """DAG object should be importable without raising exceptions."""
        assert dag is not None
        assert dag.dag_id == "etl_pipeline"

    def test_task_count_equals_five(self, dag):
        """DAG must contain exactly 5 tasks."""
        assert len(dag.tasks) == 5, (
            f"Expected 5 tasks, got {len(dag.tasks)}: {[t.task_id for t in dag.tasks]}"
        )

    def test_catchup_disabled(self, dag):
        """Catchup must be disabled to avoid backfill storms."""
        assert dag.catchup is False

    def test_schedule_is_daily(self, dag):
        """DAG should run on a daily schedule."""
        assert dag.schedule_interval in ("@daily", "0 0 * * *")

    def test_max_active_runs_is_one(self, dag):
        """Only one active run at a time prevents overlapping loads."""
        assert dag.max_active_runs == 1


class TestTaskDependencies:
    def test_task_ids_present(self, dag):
        """All expected task IDs must be registered."""
        task_ids = {t.task_id for t in dag.tasks}
        expected = {
            "wait_for_data",
            "run_glue_transform",
            "validate_data",
            "load_to_redshift",
            "notify_success",
        }
        assert expected == task_ids, f"Missing tasks: {expected - task_ids}"

    def test_task_dependencies_correct(self, dag):
        """
        Verify the linear dependency chain:
        wait_for_data >> run_glue_transform >> validate_data >> load_to_redshift >> notify_success
        """
        task_map = {t.task_id: t for t in dag.tasks}

        def downstream_ids(task_id: str) -> set[str]:
            return {t.task_id for t in task_map[task_id].downstream_list}

        assert "run_glue_transform" in downstream_ids("wait_for_data")
        assert "validate_data" in downstream_ids("run_glue_transform")
        assert "load_to_redshift" in downstream_ids("validate_data")
        assert "notify_success" in downstream_ids("load_to_redshift")

    def test_wait_for_data_has_no_upstream(self, dag):
        """wait_for_data should be the root task with no upstream dependencies."""
        task_map = {t.task_id: t for t in dag.tasks}
        root = task_map["wait_for_data"]
        assert len(root.upstream_list) == 0

    def test_notify_success_has_no_downstream(self, dag):
        """notify_success should be the terminal task."""
        task_map = {t.task_id: t for t in dag.tasks}
        terminal = task_map["notify_success"]
        assert len(terminal.downstream_list) == 0


class TestNoImportErrors:
    def test_no_import_errors(self, dag):
        """Importing the DAG module with mocked AWS operators should not raise."""
        # If we reached this point, the DAG imported cleanly
        assert dag.dag_id is not None

    def test_default_args_retries(self, dag):
        """Default retries must be configured for resilience."""
        # default_args are on the DAG; tasks inherit them
        assert dag.default_args.get("retries", 0) >= 1

    def test_tags_set(self, dag):
        """DAG should have tags for discoverability in the Airflow UI."""
        assert len(dag.tags) > 0
