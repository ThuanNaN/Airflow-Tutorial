# Deprecated Airflow 2 import path: still importable in 3.x but emits a DeprecatedImportWarning.
from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1))
def deprecated_import():
    @task
    def hello():
        return "hi"

    hello()


deprecated_import()
