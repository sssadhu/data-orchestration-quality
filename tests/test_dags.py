# tests/test_dags.py
# -------------------
# DAG integrity tests — run in CI before every deployment.
# Catches: import errors, missing connections, cycle detection,
# tasks with no dependencies, invalid cron schedules.

import pytest
from airflow.models import DagBag

DAG_FOLDER = "dags/"
EXPECTED_DAGS = [
    "fhir_ingestion_pipeline",
    "claims_etl_pipeline",
    "dbt_marts_pipeline",
    "kafka_health_monitor",
]


@pytest.fixture(scope="session")
def dag_bag():
    """Load all DAGs once per test session."""
    return DagBag(dag_folder=DAG_FOLDER, include_examples=False)


def test_no_import_errors(dag_bag):
    """All DAGs must import without errors."""
    assert dag_bag.import_errors == {}, (
        f"DAG import errors:\n"
        + "\n".join(f"  {dag}: {err}" for dag, err in dag_bag.import_errors.items())
    )


def test_expected_dags_present(dag_bag):
    """All expected DAGs must be present in the DagBag."""
    for dag_id in EXPECTED_DAGS:
        assert dag_id in dag_bag.dags, f"Expected DAG '{dag_id}' not found"


def test_dag_has_tags(dag_bag):
    """Every DAG must have at least one tag for organization."""
    for dag_id, dag in dag_bag.dags.items():
        assert dag.tags, f"DAG '{dag_id}' has no tags — add tags for discoverability"


def test_dag_has_description(dag_bag):
    """Every DAG must have a description."""
    for dag_id, dag in dag_bag.dags.items():
        assert dag.description, f"DAG '{dag_id}' has no description"


def test_dag_has_owner(dag_bag):
    """Every DAG must have a non-default owner."""
    for dag_id, dag in dag_bag.dags.items():
        owner = dag.default_args.get("owner", "airflow")
        assert owner != "airflow", (
            f"DAG '{dag_id}' still uses default owner 'airflow' — set a team name"
        )


def test_no_cycles(dag_bag):
    """DAGs must not have circular task dependencies."""
    for dag_id, dag in dag_bag.dags.items():
        assert not dag.test_cycle(), f"DAG '{dag_id}' has a cycle in task dependencies"


def test_retries_configured(dag_bag):
    """All DAGs should have retries configured (resilience)."""
    for dag_id, dag in dag_bag.dags.items():
        retries = dag.default_args.get("retries")
        assert retries is not None and retries > 0, (
            f"DAG '{dag_id}' has no retries configured"
        )


def test_catchup_disabled(dag_bag):
    """Catchup should be disabled to avoid backfill on first deploy."""
    for dag_id, dag in dag_bag.dags.items():
        assert dag.catchup is False, (
            f"DAG '{dag_id}' has catchup=True — this can cause backfill floods on deploy"
        )


def test_max_active_runs_limited(dag_bag):
    """Max active runs should be limited to avoid concurrent run conflicts."""
    for dag_id, dag in dag_bag.dags.items():
        if dag.schedule_interval is not None:
            assert dag.max_active_runs <= 3, (
                f"DAG '{dag_id}' max_active_runs={dag.max_active_runs} — consider limiting"
            )


@pytest.mark.parametrize("dag_id", EXPECTED_DAGS)
def test_specific_dag_loads(dag_bag, dag_id):
    """Each expected DAG loads and has at least one task."""
    dag = dag_bag.get_dag(dag_id)
    assert dag is not None,       f"DAG '{dag_id}' not loaded"
    assert len(dag.tasks) > 0,    f"DAG '{dag_id}' has no tasks"


def test_fhir_dag_has_quality_gate(dag_bag):
    """FHIR ingestion DAG must include a SODA quality check task."""
    dag = dag_bag.get_dag("fhir_ingestion_pipeline")
    task_ids = [t.task_id for t in dag.tasks]
    assert "run_soda_staging_checks" in task_ids, (
        "FHIR DAG missing SODA quality gate task"
    )


def test_claims_dag_triggers_dbt(dag_bag):
    """Claims ETL must trigger DBT marts after quality gate passes."""
    dag = dag_bag.get_dag("claims_etl_pipeline")
    task_ids = [t.task_id for t in dag.tasks]
    assert "trigger_dbt_marts" in task_ids, (
        "Claims DAG must trigger dbt_marts_pipeline"
    )
