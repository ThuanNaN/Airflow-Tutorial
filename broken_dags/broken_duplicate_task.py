# Deliberately confusing: the same @task function called twice. The second call gets the
# id "extract__1", so any reference to "extract" or "extract_2" points at the wrong task.
from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1))
def broken_duplicate_task():
    @task
    def extract(source: str) -> str:
        return source

    extract("a")
    extract("b")


broken_duplicate_task()
