from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parent.parent / "dags"


def test_dags_import_cleanly():
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    # DagBag captures warnings raised while parsing a DAG file (including the
    # "airflow.decorators ... is deprecated" shim warnings); none are allowed.
    assert bag.captured_warnings == {}
    assert len(bag.dags) >= 1
