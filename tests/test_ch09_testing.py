import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from helpers import cli, get_dag, run_dag, xcom_values

BROKEN = Path(__file__).resolve().parent.parent / "broken_dags"


def _dag_runs(dag_id):
    from airflow.models.dagrun import DagRun

    return DagRun.find(dag_id=dag_id)


# --- pattern 1: DagBag import-errors test ---------------------------------
def test_dagbag_has_no_import_errors_for_real_dags():
    bag = DagBag(dag_folder=str(Path(__file__).resolve().parent.parent / "dags"))
    assert bag.import_errors == {}
    assert "ch09_testing" in bag.dags


def test_dagbag_include_examples_kwarg_is_gone():
    with pytest.raises(TypeError, match="include_examples"):
        DagBag(dag_folder=str(BROKEN), include_examples=False)


def test_dagbag_reports_deliberately_broken_dag_outside_dags_folder():
    # one file, not the whole folder: broken_dags/ also holds the other deliberately broken DAGs
    bag = DagBag(dag_folder=str(BROKEN / "broken_syntax.py"))
    assert list(bag.import_errors) == [str(BROKEN / "broken_syntax.py")]
    assert "SyntaxError" in next(iter(bag.import_errors.values()))
    assert bag.dags == {}


def test_cli_list_import_errors_for_broken_dag_folder(tmp_path):
    # Own throwaway metadata DB: reserializing broken_dags/ must not leave import-error
    # rows (or remove serialized DAGs) in the DB the other tests use.
    env = dict(
        os.environ,
        AIRFLOW__CORE__DAGS_FOLDER=str(BROKEN),
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{tmp_path}/ch09-broken.db",
    )
    cli(env, "db", "migrate")
    cli(env, "dags", "reserialize")
    r = subprocess.run(["airflow", "dags", "list-import-errors"], env=env, capture_output=True, text=True)
    assert r.returncode != 0, "list-import-errors exits non-zero when there are import errors"
    assert "broken_syntax.py" in r.stdout and "SyntaxError" in r.stdout


# --- pattern 2: unit-test a @task body via .function ----------------------
def test_task_function_attribute_runs_body_without_airflow():
    dag = get_dag("ch09_testing")
    assert dag.task_dict["transform"].python_callable(4) == 17

    # the decorated object exposes the plain function too
    import importlib.util

    spec = importlib.util.spec_from_file_location("ch09_mod", Path(__file__).resolve().parent.parent / "dags" / "ch09_testing.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    assert m.transform.function(4) == 17
    assert m.extract.function() == 4


# --- pattern 3: dag.test() runs the whole DAG and CREATES a DagRun --------
def test_dag_test_creates_dag_run_and_succeeds():
    before = len(_dag_runs("ch09_testing"))
    dr, states = run_dag("ch09_testing", logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert states == {"extract": "success", "transform": "success", "load": "success"}
    assert xcom_values(dr, "transform")["return_value"] == 17
    assert len(_dag_runs("ch09_testing")) == before + 1
    assert str(dr.run_type) == "manual"


# --- pattern 4: airflow tasks test ----------------------------------------
def test_cli_tasks_test_runs_single_task():
    env = dict(os.environ)
    out = cli(env, "tasks", "test", "ch09_testing", "extract", "2026-01-02")
    assert "Done. Returned value was: 4" in out


# --- airflow tasks clear: real flags --------------------------------------
def test_tasks_clear_flags_downstream_vs_dates():
    env = dict(os.environ)
    helptext = cli(env, "tasks", "clear", "--help")
    assert "-d, --downstream" in helptext
    assert "-s, --start-date" in helptext and "-e, --end-date" in helptext
    r = subprocess.run(["airflow", "tasks", "clear", "ch09_testing", "-t", "extract", "-d", "2025-01-02"], env=env, capture_output=True, text=True)
    assert r.returncode != 0
    assert "unrecognized arguments: 2025-01-02" in r.stderr
