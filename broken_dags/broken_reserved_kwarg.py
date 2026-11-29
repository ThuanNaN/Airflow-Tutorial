# Deliberately broken: a task parameter named like a reserved context key (logical_date).
from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1))
def broken_reserved_kwarg():
    @task
    def show(logical_date):
        return str(logical_date)

    show("2025-01-01")  # passed positionally: collides with the context key of the same name


broken_reserved_kwarg()
