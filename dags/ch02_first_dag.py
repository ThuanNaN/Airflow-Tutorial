from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch02"])
def ch02_first_dag():
    print_date = BashOperator(task_id="print_date", bash_command="date +%Y")

    @task
    def say_hello() -> str:
        return "Hello, Airflow 3!"

    @task
    def done(message: str) -> None:
        print(f"received: {message}")

    print_date >> done(say_hello())


ch02_first_dag()
