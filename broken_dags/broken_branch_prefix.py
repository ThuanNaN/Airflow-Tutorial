# Deliberately broken: the branch returns the bare task id of a task inside a TaskGroup.
# The real id is "delivery.deploy_model_task" (group id + "." + task id).
from datetime import datetime

from airflow.sdk import TaskGroup, dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1))
def broken_branch_prefix():
    @task.branch
    def gate() -> str:
        return "deploy_model_task"

    with TaskGroup("delivery"):

        @task
        def deploy_model_task():
            return "deployed"

        deploy = deploy_model_task()

    gate() >> deploy


broken_branch_prefix()
