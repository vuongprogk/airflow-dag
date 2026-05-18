"""
Unit tests for the git_sync DAG.
Run with: pytest tests/
"""
import pytest
from airflow.models import DagBag


DAG_ID = "git_sync"
DAG_FILE = "dags/git_sync_dag.py"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder="dags", include_examples=False)


def test_dag_loaded(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
    assert DAG_ID in dagbag.dags, f"DAG '{DAG_ID}' not found in DagBag"


def test_dag_has_expected_tasks(dagbag):
    dag = dagbag.get_dag(DAG_ID)
    task_ids = {t.task_id for t in dag.tasks}
    expected = {
        "branch_clone_or_pull",
        "git_clone",
        "git_fetch",
        "log_sync_status",
        "post_sync_hook",
    }
    assert expected == task_ids, f"Task mismatch. Got: {task_ids}"


def test_dag_schedule(dagbag):
    dag = dagbag.get_dag(DAG_ID)
    assert dag.schedule_interval == "*/15 * * * *"


def test_dag_max_active_runs(dagbag):
    dag = dagbag.get_dag(DAG_ID)
    assert dag.max_active_runs == 1, "max_active_runs should be 1 to avoid concurrent syncs"


def test_no_catchup(dagbag):
    dag = dagbag.get_dag(DAG_ID)
    assert dag.catchup is False
