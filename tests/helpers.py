"""Shared helpers: run a DAG in-process via dag.test() and read states from the metadata DB."""
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parent.parent / "dags"


def get_dag(dag_id):
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert dag_id in bag.dags, f"{dag_id} not found; have {sorted(bag.dags)}"
    return bag.dags[dag_id]


def run_dag(dag_id, **kwargs):
    """Run the DAG once with dag.test(); return (dag_run, {task_id: state})."""
    dag = get_dag(dag_id)
    dr = dag.test(**kwargs)
    states = {ti.task_id: str(ti.state) for ti in dr.get_task_instances()}
    return dr, states


def xcom_values(dr, task_id, keys=("return_value",)):
    """Pull XCom values for one task of a DagRun with the public TaskInstance.xcom_pull()."""
    ti = next(t for t in dr.get_task_instances() if t.task_id == task_id)
    return {k: ti.xcom_pull(task_ids=task_id, key=k) for k in keys}
