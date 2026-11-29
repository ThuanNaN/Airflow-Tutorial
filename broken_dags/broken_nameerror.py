# Deliberately broken: `dag` is used without being imported.
from airflow.sdk import task


@dag(schedule=None)
def broken_nameerror():
    @task
    def hello():
        return "hi"

    hello()


broken_nameerror()
