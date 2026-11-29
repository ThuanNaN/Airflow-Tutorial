from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial"])
def hello():
    @task
    def greeting() -> str:
        return "Hello, Airflow 3!"

    @task
    def show(message: str) -> None:
        print(message)

    show(greeting())


hello()
