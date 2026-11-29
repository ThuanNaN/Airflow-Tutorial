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


def xcoms(dag_id, run_id):
    """Return {(task_id, key): value} for a run, read from the metadata DB."""
    from airflow.models.xcom import XComModel
    from airflow.utils.session import create_session

    with create_session() as session:
        rows = (
            session.query(XComModel)
            .filter(XComModel.dag_id == dag_id, XComModel.run_id == run_id)
            .all()
        )
        return {(r.task_id, r.key): r.value for r in rows}
