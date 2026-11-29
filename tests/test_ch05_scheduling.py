import time
from datetime import datetime, timezone

from helpers import cli, get_dag, real_scheduler, run_dag, xcom_values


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


def test_producer_emits_asset_event_and_consumer_run_has_no_logical_date():
    from airflow.models.asset import AssetEvent
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    def register_and_produce(env):
        # Register the DAGs (and their assets) in the metadata DB first, otherwise
        # the producer's asset event has no consumer to queue a run for.
        cli(env, "dags", "reserialize")
        cli(env, "dags", "unpause", "ch05_asset_consumer")
        _, states = run_dag("ch05_asset_producer")
        assert states == {"write_report": "success"}
        with create_session() as s:
            assert s.query(AssetEvent).count() == 1

    # The consumer run is created by the scheduler and its task runs through the
    # execution API server, so start both for real.
    state = None
    runs = []
    diag = ""
    with real_scheduler(before_start=register_and_produce) as (env, tails):
        try:
            deadline = time.time() + 120
            while time.time() < deadline:
                runs = [r for r in DagRun.find(dag_id="ch05_asset_consumer") if str(r.run_type) == "asset_triggered"]
                if runs:
                    tis = runs[0].get_task_instances()
                    state = str(tis[0].state) if tis else None
                    if state in ("success", "failed"):
                        break
                time.sleep(2)
        finally:
            if state != "success":
                diag = tails()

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
