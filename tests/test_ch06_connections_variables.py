import os
import subprocess

from helpers import run_dag, xcom_values

ENV = {
    "AIRFLOW_VAR_CH06_GREETING": "HeLLo-World",
    "AIRFLOW_VAR_CH06_DB_PASSWORD": "s3cr3t-value",
    "AIRFLOW_CONN_CH06_DB": "postgres://tutor:pw123@db.example.com:5433/lab",
}


def test_env_variable_template_and_connection(monkeypatch):
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    dr, states = run_dag("ch06_connections_variables")
    assert set(states.values()) == {"success"}, states

    var = xcom_values(dr, "read_variable")["return_value"]
    assert var["from_env"] == "HeLLo-World"
    assert var["default_form"] == "fallback"
    assert var["missing_raises"] == "AirflowRuntimeError:VARIABLE_NOT_FOUND"

    # {{ var.value.<name> }} reads the env var too (no row in the DB)
    assert xcom_values(dr, "render_template")["return_value"] == "HeLLo-World"

    conn = xcom_values(dr, "read_connection")["return_value"]
    assert conn == {
        "conn_type": "postgres",
        "host": "db.example.com",
        "port": 5433,
        "login": "tutor",
        "schema": "lab",
        "has_password": True,
    }


def test_variable_is_not_in_database(monkeypatch):
    """The value comes from the environment only: the metadata DB has no row."""
    from airflow.models.variable import Variable as DbVariable
    from airflow.utils.session import create_session

    monkeypatch.setenv("AIRFLOW_VAR_CH06_GREETING", "HeLLo-World")
    run_dag("ch06_connections_variables")
    with create_session() as s:
        assert s.query(DbVariable).filter(DbVariable.key == "ch06_greeting").count() == 0


def test_cli_reads_env_connection():
    env = dict(os.environ, AIRFLOW_CONN_CH06_DB=ENV["AIRFLOW_CONN_CH06_DB"])
    out = subprocess.run(["airflow", "connections", "get", "ch06_db", "-o", "json"], env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stdout + out.stderr
    assert "db.example.com" in out.stdout
