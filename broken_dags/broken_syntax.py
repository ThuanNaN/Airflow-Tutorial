# Deliberately broken DAG file, kept OUTSIDE dags/ so the real DAG folder stays import-clean.
from airflow.sdk import dag


@dag(schedule=None)
def broken():
    message = "unterminated string


broken()
