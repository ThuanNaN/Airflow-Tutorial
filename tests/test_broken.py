"""Each broken DAG in broken_dags/ is loaded or run explicitly and must fail with its recorded error."""
import json
import os
import shutil
import subprocess
import tempfile
import time
import warnings
from pathlib import Path

import pytest

from helpers import cli, real_scheduler

BROKEN = Path(__file__).resolve().parent.parent / "broken_dags"
PRODUCER = '''from datetime import datetime

from airflow.sdk import Asset, dag, task

ASSET = Asset("file:///tmp/broken_asset_logical_date/report.csv")


@dag(schedule=None, start_date=datetime(2025, 1, 1))
def broken_asset_producer():
    @task(outlets=[ASSET])
    def write_report() -> None:
        print("report written")

    write_report()


broken_asset_producer()
'''


@pytest.fixture
def one_dag_folder():
    """Return a function that copies the named broken file into a fresh folder and returns it."""
    made = []

    def make(name):
        d = Path(tempfile.mkdtemp(prefix="broken-"))
        made.append(d)
        shutil.copy(BROKEN / name, d / name)
        return d

    yield make
    for d in made:
        shutil.rmtree(d, ignore_errors=True)


def load(folder):
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(folder))


def dags_test(folder, dag_id):
    """`airflow dags test` in a subprocess whose DAG folder holds only the broken file."""
    env = dict(os.environ, AIRFLOW__CORE__DAGS_FOLDER=str(folder))
    r = subprocess.run(["airflow", "dags", "test", dag_id], env=env, capture_output=True, text=True, timeout=180)
    return r, r.stdout + r.stderr


def task_states(dag_id):
    from airflow.models.dagrun import DagRun

    runs = DagRun.find(dag_id=dag_id)
    assert len(runs) == 1, runs
    return {ti.task_id: str(ti.state) for ti in runs[0].get_task_instances()}, str(runs[0].state)


def test_missing_dag_import_is_a_name_error(one_dag_folder):
    bag = load(one_dag_folder("broken_nameerror.py"))
    assert bag.dags == {}
    (error,) = bag.import_errors.values()
    assert error.strip().splitlines()[-1] == "NameError: name 'dag' is not defined"


def test_syntax_error_file(one_dag_folder):
    bag = load(one_dag_folder("broken_syntax.py"))
    (error,) = bag.import_errors.values()
    assert error.strip().splitlines()[-1] == "SyntaxError: unterminated string literal (detected at line 7)"


def test_reserved_kwarg_positional_collision(one_dag_folder):
    folder = one_dag_folder("broken_reserved_kwarg.py")
    assert load(folder).import_errors == {}  # parses fine; fails when the task runs
    r, out = dags_test(folder, "broken_reserved_kwarg")
    diag = out[-3000:]
    assert r.returncode == 1, diag
    assert "ValueError: The key 'logical_date' in args is a part of kwargs and therefore reserved." in out, diag
    states, run_state = task_states("broken_reserved_kwarg")
    assert states == {"show": "failed"} and run_state == "failed"


def test_branch_without_group_prefix(one_dag_folder):
    folder = one_dag_folder("broken_branch_prefix.py")
    bag = load(folder)
    assert bag.import_errors == {}
    assert sorted(bag.dags["broken_branch_prefix"].task_dict) == ["delivery.deploy_model_task", "gate"]
    r, out = dags_test(folder, "broken_branch_prefix")
    diag = out[-3000:]
    assert r.returncode == 1, diag
    assert "airflow.sdk.exceptions.AirflowException: 'branch_task_ids' must contain only valid task_ids. Invalid tasks found: {'deploy_model_task'}." in out, diag
    states, run_state = task_states("broken_branch_prefix")
    assert states["gate"] == "failed" and run_state == "failed"
    assert states["delivery.deploy_model_task"] != "success"


def test_same_task_called_twice_gets_suffixed_id(one_dag_folder):
    bag = load(one_dag_folder("broken_duplicate_task.py"))
    assert bag.import_errors == {}
    assert sorted(bag.dags["broken_duplicate_task"].task_dict) == ["extract", "extract__1"]


# the deprecation warnings are the point of this file; keep them out of pytest's own summary
def test_deprecated_import_is_caught_by_captured_warnings(one_dag_folder):
    with warnings.catch_warnings(record=True):  # swallow what the parse also re-emits to pytest
        warnings.simplefilter("always")
        bag = load(one_dag_folder("deprecated_import.py"))
    assert bag.import_errors == {}
    (messages,) = bag.captured_warnings.values()
    text = " | ".join(messages)
    assert "DeprecatedImportWarning: The `airflow.decorators.dag` attribute is deprecated. Please use `'airflow.sdk.dag'`." in text
    assert "DeprecatedImportWarning: The `airflow.decorators.task` attribute is deprecated. Please use `'airflow.sdk.task'`." in text


def test_asset_triggered_run_has_no_logical_date_key(one_dag_folder):
    from airflow.models.dagrun import DagRun

    folder = one_dag_folder("broken_asset_logical_date.py")
    (folder / "producer.py").write_text(PRODUCER)
    extra = {"AIRFLOW__CORE__DAGS_FOLDER": str(folder)}

    def register_and_produce(env):
        cli(env, "dags", "reserialize")
        cli(env, "dags", "unpause", "broken_asset_logical_date")
        cli(env, "dags", "test", "broken_asset_producer")

    def forget_events():  # the metadata DB is shared with other tests (ch05 counts AssetEvents)
        from airflow.models.asset import AssetEvent
        from airflow.utils.session import create_session

        with create_session() as s:
            s.query(AssetEvent).filter(AssetEvent.source_dag_id == "broken_asset_producer").delete()

    state, runs, diag = None, [], ""
    try:
        with real_scheduler(extra_env=extra, before_start=register_and_produce) as (env, tails):
            try:
                deadline = time.time() + 120
                while time.time() < deadline:
                    runs = [r for r in DagRun.find(dag_id="broken_asset_logical_date") if str(r.run_type) == "asset_triggered"]
                    if runs:
                        tis = runs[0].get_task_instances()
                        state = str(tis[0].state) if tis else None
                        if state in ("success", "failed"):
                            break
                    time.sleep(2)
            finally:
                diag = tails()
            errors = []  # structured task-log records of the failed attempt: (exc_type, exc_value)
            for p in Path(env.get("AIRFLOW_HOME", "/opt/airflow")).rglob("attempt=*.log"):
                if "broken_asset_logical_date" not in str(p):
                    continue
                for line in p.read_text().splitlines():
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    errors += [(d.get("exc_type"), d.get("exc_value")) for d in record.get("error_detail", [])]
    finally:
        forget_events()
    assert len(runs) == 1, f"no asset_triggered run{diag}"
    assert state == "failed", f"state={state}{diag}"
    assert ("KeyError", "'logical_date'") in errors, f"{errors}{diag}"  # i.e. KeyError: 'logical_date'
