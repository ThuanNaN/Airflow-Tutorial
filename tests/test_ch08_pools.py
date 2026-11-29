import itertools
import os
import uuid

import subprocess

import pytest

from helpers import cli, real_scheduler, run_dag, wait_dag_run


@pytest.fixture(autouse=True)
def restore_state():
    """Leave no pool and no unpaused ch08 DAG behind, so tests do not depend on order."""
    yield
    env = dict(os.environ)
    subprocess.run(["airflow", "pools", "delete", "ch08_pool"], env=env, capture_output=True)
    for dag_id in ("ch08_pools", "ch08_max_active"):
        subprocess.run(["airflow", "dags", "pause", dag_id], env=env, capture_output=True)


def _intervals(run):
    return sorted((ti.start_date, ti.end_date, ti.task_id) for ti in run.get_task_instances())


def _max_concurrency(run):
    """Largest number of task instances running at the same time, from DB timestamps."""
    ivs = _intervals(run)
    events = sorted([(s, 1) for s, _, _ in ivs] + [(e, -1) for _, e, _ in ivs])
    cur = peak = 0
    for _, d in events:
        cur += d
        peak = max(peak, cur)
    return peak


def _trigger_and_wait(env, tails, dag_id):
    run_id = f"ch08_{uuid.uuid4().hex[:8]}"
    cli(env, "dags", "reserialize")
    cli(env, "dags", "unpause", dag_id)
    cli(env, "dags", "trigger", dag_id, "--run-id", run_id)
    run = wait_dag_run(dag_id, run_id, 240, tails)
    assert str(run.state) == "success", f"{dag_id} {run.state}{tails()}"
    return run


def test_pool_cli_set_get_list():
    env = dict(os.environ)
    cli(env, "pools", "set", "ch08_pool", "1", "one slot")
    assert "ch08_pool" in cli(env, "pools", "list")
    assert "one slot" in cli(env, "pools", "get", "ch08_pool")


def test_pool_of_one_slot_serialises_tasks_under_real_scheduler():
    with real_scheduler() as (env, tails):
        cli(env, "pools", "set", "ch08_pool", "1", "one slot")
        run = _trigger_and_wait(env, tails, "ch08_pools")
        ivs = _intervals(run)
        assert len(ivs) == 3
        for (s1, e1, t1), (s2, e2, t2) in itertools.pairwise(ivs):
            assert e1 <= s2, f"{t1} [{s1}..{e1}] overlaps {t2} [{s2}..{e2}]{tails()}"
        assert _max_concurrency(run) == 1


def test_control_pool_of_three_slots_allows_overlap():
    with real_scheduler() as (env, tails):
        cli(env, "pools", "set", "ch08_pool", "3", "three slots")
        run = _trigger_and_wait(env, tails, "ch08_pools")
        assert _max_concurrency(run) > 1, f"{_intervals(run)}{tails()}"


def test_max_active_tasks_caps_dag_concurrency():
    with real_scheduler() as (env, tails):
        run = _trigger_and_wait(env, tails, "ch08_max_active")
        assert len(_intervals(run)) == 4
        assert _max_concurrency(run) == 2, f"{_intervals(run)}{tails()}"


def test_dag_level_parameter_name():
    from helpers import get_dag

    assert get_dag("ch08_max_active").max_active_tasks == 2


def test_dags_test_runs_tasks_one_by_one_regardless_of_pool():
    """dags test is in-process and serial: it says nothing about pool enforcement."""
    _, states = run_dag("ch08_max_active")
    assert set(states.values()) == {"success"}
