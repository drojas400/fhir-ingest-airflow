"""DAG integrity tests: every DAG must import cleanly and keep its expected shape."""
import pytest

try:  # Airflow 3.x location
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # fallback for older layouts
    from airflow.models.dagbag import DagBag

from conftest import DAGS_FOLDER

EXPECTED_TASKS = {
    "extract_patient",
    "extract_observation",
    "load_core_patient",
    "load_core_observation",
    "quality_checks",
}


@pytest.fixture(scope="session")
def dag_bag():
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_no_import_errors(dag_bag):
    assert dag_bag.import_errors == {}, f"DAG import errors: {dag_bag.import_errors}"


def test_fhir_ingest_dag_is_loaded(dag_bag):
    assert "fhir_ingest" in dag_bag.dags


def test_fhir_ingest_has_expected_tasks(dag_bag):
    assert set(dag_bag.dags["fhir_ingest"].task_ids) == EXPECTED_TASKS
