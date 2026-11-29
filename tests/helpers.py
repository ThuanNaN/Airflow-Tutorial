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


# --- real scheduler + api-server (needed when behaviour depends on the scheduler) ---
import contextlib
import os
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _stop(proc):
    proc.terminate()
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def _wait_http(url, deadline, what):
    last = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                if r.status == 200:
                    return
        except Exception as e:  # server not up yet
            last = e
        time.sleep(1)
    raise AssertionError(f"{what} not ready at {url}: {last!r}")


def cli(env, *args):
    """Run an `airflow` CLI command and return stdout; raise with output on failure."""
    r = subprocess.run(["airflow", *args], env=env, capture_output=True, text=True)
    assert r.returncode == 0, f"airflow {' '.join(args)} failed:\n{r.stdout}\n{r.stderr}"
    return r.stdout


@contextlib.contextmanager
def real_scheduler(extra_env=None, dag_processor=False, before_start=None):
    """Start `airflow api-server` + `airflow scheduler`; yield (env, tails) and always clean up.

    `tails()` returns the log tails, to attach to assertion messages.
    `before_start(env)`, if given, runs after the env is built but before any process
    starts (e.g. to reserialize DAGs or emit events the scheduler must find on boot).
    """
    port = _free_port()
    env = dict(
        os.environ,
        AIRFLOW__API_AUTH__JWT_SECRET="tutorial-secret",
        AIRFLOW__CORE__EXECUTOR="LocalExecutor",
        AIRFLOW__CORE__EXECUTION_API_SERVER_URL=f"http://localhost:{port}/execution/",
        **(extra_env or {}),
    )
    log_dir = tempfile.mkdtemp(prefix="sched-")
    logs = {n: os.path.join(log_dir, f"{n}.log") for n in ("api-server", "scheduler", "dag-processor")}

    def tails():
        out = ""
        for n, path in logs.items():
            if os.path.exists(path):
                with open(path) as f:
                    out += f"\n--- {n} log (tail) ---\n" + "".join(f.readlines()[-60:])
        return out

    procs = []
    try:
        try:
            if before_start is not None:
                before_start(env)
            with open(logs["api-server"], "w") as f:
                procs.append(subprocess.Popen(["airflow", "api-server", "--port", str(port)], env=env, stdout=f, stderr=subprocess.STDOUT))
            _wait_http(f"http://localhost:{port}/api/v2/version", time.time() + 90, "api-server")
            with open(logs["scheduler"], "w") as f:
                procs.append(subprocess.Popen(["airflow", "scheduler"], env=env, stdout=f, stderr=subprocess.STDOUT))
            if dag_processor:  # DAG-level callbacks are executed by the dag-processor
                with open(logs["dag-processor"], "w") as f:
                    procs.append(subprocess.Popen(["airflow", "dag-processor"], env=env, stdout=f, stderr=subprocess.STDOUT))
        except Exception as e:
            raise AssertionError(f"start-up failed: {e!r}{tails()}") from e
        yield env, tails
    finally:
        for p in procs:
            _stop(p)
        shutil.rmtree(log_dir, ignore_errors=True)


def wait_dag_run(dag_id, run_id, timeout, tails):
    """Poll the metadata DB until the DagRun reaches a final state; return the DagRun."""
    from airflow.models.dagrun import DagRun

    deadline = time.time() + timeout
    run = None
    while time.time() < deadline:
        run = next((r for r in DagRun.find(dag_id=dag_id) if r.run_id == run_id), None)
        if run is not None and str(run.state) in ("success", "failed"):
            return run
        time.sleep(2)
    raise AssertionError(f"{dag_id}/{run_id} did not finish within {timeout}s, state={getattr(run, 'state', None)}{tails()}")
