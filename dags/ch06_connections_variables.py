from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import BaseHook, Variable, dag, task
from airflow.sdk.exceptions import AirflowRuntimeError


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch06"])
def ch06_connections_variables():
    @task
    def read_variable() -> dict:
        # Value supplied ONLY by the env var AIRFLOW_VAR_CH06_GREETING (no DB row).
        try:
            Variable.get("ch06_missing")
            missing = "no error"
        except AirflowRuntimeError as e:
            # airflow.sdk.Variable raises AirflowRuntimeError, not KeyError
            missing = f"{type(e).__name__}:{e.error.error.value}"
        return {
            "from_env": Variable.get("ch06_greeting"),
            "default_form": Variable.get("ch06_missing", default="fallback"),
            "missing_raises": missing,
        }

    # The template engine resolves {{ var.value.<name> }} through the same lookup.
    render_template = PythonOperator(
        task_id="render_template",
        python_callable=lambda value: value,
        op_kwargs={"value": "{{ var.value.ch06_greeting }}"},
    )

    @task
    def read_connection() -> dict:
        # Connection defined by the env var AIRFLOW_CONN_CH06_DB (URI form).
        c = BaseHook.get_connection("ch06_db")
        return {
            "conn_type": c.conn_type,
            "host": c.host,
            "port": c.port,
            "login": c.login,
            "schema": c.schema,
            "has_password": bool(c.password),
        }

    @task
    def log_values() -> None:
        # Masking demo: only what the task log shows is recorded in docs/verified-outputs.md.
        print("normal variable   :", Variable.get("ch06_greeting"))
        print("password variable :", Variable.get("ch06_db_password", default="(unset)"))
        print("connection password:", BaseHook.get_connection("ch06_db").password)

    [read_variable(), render_template, read_connection(), log_values()]


ch06_connections_variables()
