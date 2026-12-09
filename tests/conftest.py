"""Configure an isolated Airflow environment before any Airflow import."""
import os
import sys
import tempfile
from pathlib import Path

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"

# Make `fhir_lib` importable in unit tests, the same way Airflow does at runtime.
sys.path.insert(0, str(DAGS_FOLDER))

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow_test_"))
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS_FOLDER)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
