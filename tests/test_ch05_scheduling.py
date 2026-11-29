import os
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request
from datetime import datetime, timezone

from helpers import get_dag, run_dag, xcom_values


def test_cron_is_trigger_timetable_with_equal_interval_bounds():
    dag = get_dag("ch05_scheduling")
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.catchup is False

    when = datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)
    dr, states = run_dag("ch05_scheduling", logical_date=when)
    assert states == {"show_times": "success"}
    got = xcom_values(dr, "show_times")["return_value"]
    assert got == {
        "logical_date": "2026-01-01T02:00:00+00:00",
        "data_interval_start": "2026-01-01T02:00:00+00:00",
        "data_interval_end": "2026-01-01T02:00:00+00:00",
    }


def test_asset_dags_use_asset_timetable():
    consumer = get_dag("ch05_asset_consumer")
    assert type(consumer.timetable).__name__ == "AssetTriggeredTimetable"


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


def test_producer_emits_asset_event_and_consumer_run_has_no_logical_date():
    from airflow.models.asset import AssetEvent
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    port = _free_port()
    env = dict(
        os.environ,
        AIRFLOW__API_AUTH__JWT_SECRET="tutorial-secret",
        AIRFLOW__CORE__EXECUTOR="LocalExecutor",
        AIRFLOW__CORE__EXECUTION_API_SERVER_URL=f"http://localhost:{port}/execution/",
    )
    # Register the DAGs (and their assets) in the metadata DB first, otherwise
    # the producer's asset event has no consumer to queue a run for.
    subprocess.run(["airflow", "dags", "reserialize"], env=env, check=True, capture_output=True)
    subprocess.run(["airflow", "dags", "unpause", "ch05_asset_consumer"], env=env, check=True, capture_output=True)

    _, states = run_dag("ch05_asset_producer")
    assert states == {"write_report": "success"}
    with create_session() as s:
        assert s.query(AssetEvent).count() == 1

    # The consumer run is created by the scheduler and its task runs through the
    # execution API server, so start both for real.
    log_dir = tempfile.mkdtemp(prefix="ch05-")
    logs = {n: os.path.join(log_dir, f"{n}.log") for n in ("api-server", "scheduler")}

    def tails():
        out = ""
        for n, path in logs.items():
            if os.path.exists(path):
                with open(path) as f:
                    out += f"\n--- {n} log (tail) ---\n" + "".join(f.readlines()[-60:])
        return out

    procs = []
    state = None
    runs = []
    try:
        try:
            with open(logs["api-server"], "w") as f:
                procs.append(subprocess.Popen(["airflow", "api-server", "--port", str(port)], env=env, stdout=f, stderr=subprocess.STDOUT))
            _wait_http(f"http://localhost:{port}/api/v2/version", time.time() + 90, "api-server")
            with open(logs["scheduler"], "w") as f:
                procs.append(subprocess.Popen(["airflow", "scheduler"], env=env, stdout=f, stderr=subprocess.STDOUT))

            deadline = time.time() + 120
            while time.time() < deadline:
                runs = [r for r in DagRun.find(dag_id="ch05_asset_consumer") if str(r.run_type) == "asset_triggered"]
                if runs:
                    tis = runs[0].get_task_instances()
                    state = str(tis[0].state) if tis else None
                    if state in ("success", "failed"):
                        break
                time.sleep(2)
        except Exception as e:
            raise AssertionError(f"start-up/wait sequence failed: {e!r}{tails()}") from e
    finally:
        for p in procs:
            _stop(p)
        diag = tails() if state != "success" else ""
        shutil.rmtree(log_dir, ignore_errors=True)

    assert len(runs) == 1, f"expected exactly one asset_triggered consumer run, got {len(runs)}{diag}"
    run = runs[0]
    assert state == "success", f"consumer task state={state}{diag}"

    assert str(run.run_type) == "asset_triggered"  # ORM column is a plain str
    assert run.logical_date is None
    got = xcom_values(run, "read_context")["return_value"]
    assert got["logical_date"] is None
    assert got["logical_date_in_context"] is False
    assert got["dag_run_logical_date"] is None
    assert got["run_type"] == "asset_triggered"
