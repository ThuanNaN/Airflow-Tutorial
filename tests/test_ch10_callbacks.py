import json
import os
import shutil
import tempfile
import time
import uuid

import pytest

from helpers import cli, real_scheduler, run_dag, wait_dag_run


@pytest.fixture
def out_dir(monkeypatch):
    d = tempfile.mkdtemp(prefix="ch10-")
    monkeypatch.setenv("CH10_OUT_DIR", d)
    yield d
    shutil.rmtree(d, ignore_errors=True)


def _read(d, name):
    with open(os.path.join(d, f"{name}.json")) as f:
        return json.load(f)


def _wait_files(d, names, timeout, tails=lambda: ""):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if all(os.path.exists(os.path.join(d, f"{n}.json")) for n in names):
            return
        time.sleep(1)
    raise AssertionError(f"callback files {names} not written in {timeout}s; have {os.listdir(d)}{tails()}")


def _check_payloads(d):
    task, dag = _read(d, "task"), _read(d, "dag")
    # task-level callback: has the exception, no `reason`
    assert "ValueError" in task["exception"] and "forced failure" in task["exception"]
    assert "exception" in task["context_keys"] and "reason" not in task["context_keys"]
    assert task["has_ti"] and task["ti_task_id"] == "boom" and task["dag_id"] == "ch10_callbacks"
    # DAG-level callback: has `reason`, no `exception`; `ti` IS present here (the failed task), per observation
    assert dag["reason"] == "task_failure"
    assert "reason" in dag["context_keys"] and "exception" not in dag["context_keys"]
    assert dag["has_ti"] and dag["ti_task_id"] == "boom"
    for common in ("dag", "dag_run", "run_id", "ti", "task_instance", "params"):
        assert common in task["context_keys"] and common in dag["context_keys"]


def test_callbacks_fire_on_forced_failure_in_process(out_dir):
    dr, states = run_dag("ch10_callbacks")
    assert states == {"boom": "failed"}
    assert str(dr.state) == "failed"
    _check_payloads(out_dir)


def test_callbacks_fire_under_real_scheduler_and_dag_processor(out_dir):
    with real_scheduler(dag_processor=True) as (env, tails):
        run_id = f"ch10_{uuid.uuid4().hex[:8]}"
        cli(env, "dags", "reserialize")
        cli(env, "dags", "unpause", "ch10_callbacks")
        cli(env, "dags", "trigger", "ch10_callbacks", "--run-id", run_id)
        run = wait_dag_run("ch10_callbacks", run_id, 240, tails)
        assert str(run.state) == "failed"
        assert {ti.task_id: str(ti.state) for ti in run.get_task_instances()} == {"boom": "failed"}
        _wait_files(out_dir, ["task", "dag"], 90, tails)
    _check_payloads(out_dir)


def test_notifier_class_is_callable_callback_with_templated_message(out_dir):
    _, states = run_dag("ch10_notifier")
    assert states == {"boom": "failed"}
    assert _read(out_dir, "notifier") == {"message": "ch10_notifier failed: boom"}
