from datetime import datetime

from airflow.sdk import dag, task


@task
def extract() -> int:
    return 4


@task
def transform(value: int) -> int:
    return value * value + 1


@task
def load(value: int) -> None:
    print(f"loaded {value}")


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch09"])
def ch09_testing():
    # The task IDs are "extract", "transform", "load" (the function names).
    load(transform(extract()))


ch09_testing()
