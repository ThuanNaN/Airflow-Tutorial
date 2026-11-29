from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch04"])
def ch04_branching():
    # --- Branching: return the task_id (or list of task_ids) to follow ---
    @task.branch
    def choose() -> str:
        row_count = 10
        return "branch_big" if row_count > 5 else "branch_small"

    branch_big = EmptyOperator(task_id="branch_big")
    branch_small = EmptyOperator(task_id="branch_small")

    # The default rule (all_success) would skip the join because one parent is
    # skipped. none_failed_min_one_success: no failures, at least one success.
    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
    after_join = EmptyOperator(task_id="after_join")

    choose() >> [branch_big, branch_small] >> join >> after_join

    # --- Short circuit: a falsy return skips all downstream tasks ---
    @task.short_circuit
    def only_if_data() -> bool:
        return False

    load = EmptyOperator(task_id="load")
    notify = EmptyOperator(task_id="notify")

    only_if_data() >> load >> notify


ch04_branching()
