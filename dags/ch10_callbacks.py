import json
import os
from datetime import datetime
from pathlib import Path

from airflow.sdk import BaseNotifier, dag, task


def _record(kind: str, context) -> None:
    """Write what a callback received to <CH10_OUT_DIR>/<kind>.json (the test reads these files)."""
    out = Path(os.environ.get("CH10_OUT_DIR", "/tmp/ch10"))
    out.mkdir(parents=True, exist_ok=True)
    ti = context.get("ti")
    payload = {
        "kind": kind,
        "context_keys": sorted(context.keys()),
        "has_ti": ti is not None,
        "ti_task_id": getattr(ti, "task_id", None),
        "dag_id": context["dag"].dag_id if "dag" in context else None,
        "exception": repr(context.get("exception")),
        "reason": context.get("reason"),
    }
    (out / f"{kind}.json").write_text(json.dumps(payload, default=str))


def task_failed(context) -> None:
    _record("task", context)


def dag_failed(context) -> None:
    _record("dag", context)


@dag(
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"on_failure_callback": task_failed},  # task level: applies to every task
    on_failure_callback=dag_failed,  # DAG level: fires when the DagRun fails
    tags=["tutorial", "ch10"],
)
def ch10_callbacks():
    @task
    def boom() -> None:
        raise ValueError("forced failure for the callback demo")

    boom()


ch10_callbacks()


class FileNotifier(BaseNotifier):
    """A minimal Notifier: callable as a callback, `message` is a templated field."""

    template_fields = ("message",)

    def __init__(self, message: str):
        super().__init__()
        self.message = message

    def notify(self, context) -> None:
        out = Path(os.environ.get("CH10_OUT_DIR", "/tmp/ch10"))
        out.mkdir(parents=True, exist_ok=True)
        (out / "notifier.json").write_text(json.dumps({"message": self.message}))


@dag(
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"on_failure_callback": FileNotifier("{{ dag.dag_id }} failed: {{ ti.task_id }}")},
    tags=["tutorial", "ch10"],
)
def ch10_notifier():
    @task
    def boom() -> None:
        raise ValueError("forced failure for the notifier demo")

    boom()


ch10_notifier()
