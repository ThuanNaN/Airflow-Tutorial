import os
import subprocess
import time
from datetime import datetime, timezone

from helpers import get_dag, run_dag, xcoms


def test_cron_is_trigger_timetable_with_equal_interval_bounds():
    dag = get_dag("ch05_scheduling")
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.catchup is False

    when = datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)
    dr, states = run_dag("ch05_scheduling", logical_date=when)
    assert states == {"show_times": "success"}
    got = xcoms("ch05_scheduling", dr.run_id)[("show_times", "return_value")]
    assert got == {
        "logical_date": "2026-01-01T02:00:00+00:00",
        "data_interval_start": "2026-01-01T02:00:00+00:00",
        "data_interval_end": "2026-01-01T02:00:00+00:00",
    }


def test_asset_dags_use_asset_timetable():
    consumer = get_dag("ch05_asset_consumer")
    assert type(consumer.timetable).__name__ == "AssetTriggeredTimetable"


def test_producer_emits_asset_event_and_consumer_run_has_no_logical_date():
    from airflow.models.asset import AssetEvent
    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.utils.session import create_session

    # Register the DAGs (and their assets) in the metadata DB first, otherwise
    # the producer's asset event has no consumer to queue a run for.
    env = dict(
        os.environ,
        AIRFLOW__API_AUTH__JWT_SECRET="tutorial-secret",
        AIRFLOW__CORE__EXECUTOR="LocalExecutor",
    )
    subprocess.run(["airflow", "dags", "reserialize"], env=env, check=True, capture_output=True)
    subprocess.run(["airflow", "dags", "unpause", "ch05_asset_consumer"], env=env, check=True, capture_output=True)

    _, states = run_dag("ch05_asset_producer")
    assert states == {"write_report": "success"}
    with create_session() as s:
        assert s.query(AssetEvent).count() == 1

    # The consumer run is created by the scheduler, and its task is executed
    # through the execution API server, so start both for real.
    procs = [
        subprocess.Popen(["airflow", "api-server", "--port", "8080"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL),
    ]
    time.sleep(10)
    procs.append(subprocess.Popen(["airflow", "scheduler"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    try:
        deadline = time.time() + 100
        state = None
        while time.time() < deadline:
            with create_session() as s:
                ti = s.query(TaskInstance).filter(TaskInstance.dag_id == "ch05_asset_consumer").first()
                state = str(ti.state) if ti else None
            if state in ("success", "failed"):
                break
            time.sleep(2)
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(timeout=30)

    assert state == "success"
    with create_session() as s:
        runs = s.query(DagRun).filter(DagRun.dag_id == "ch05_asset_consumer").all()
        assert len(runs) == 1
        assert str(runs[0].run_type) == "asset_triggered"
        assert runs[0].logical_date is None
        run_id = runs[0].run_id
    got = xcoms("ch05_asset_consumer", run_id)[("read_context", "return_value")]
    assert got["logical_date"] is None
    assert got["logical_date_in_context"] is False
    assert got["dag_run_logical_date"] is None
    assert got["run_type"] == "asset_triggered"
