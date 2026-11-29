import time
from datetime import datetime

from airflow.sdk import dag, task

POOL = "ch08_pool"
HOLD_SECONDS = 3  # long enough that unserialised tasks would visibly overlap


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch08"])
def ch08_pools():
    """Three independent tasks share a pool with ONE slot, so they run one at a time."""

    @task(pool=POOL)
    def work(n: int) -> int:
        time.sleep(HOLD_SECONDS)
        return n

    work.override(task_id="work_a")(1)
    work.override(task_id="work_b")(2)
    work.override(task_id="work_c")(3)


ch08_pools()


@dag(
    dag_id="ch08_max_active",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_tasks=2,  # DAG-level cap on concurrently running task instances
    tags=["tutorial", "ch08"],
)
def ch08_max_active():
    @task
    def work(n: int) -> int:
        time.sleep(HOLD_SECONDS)
        return n

    for i in range(4):
        work.override(task_id=f"work_{i}")(i)


ch08_max_active()
