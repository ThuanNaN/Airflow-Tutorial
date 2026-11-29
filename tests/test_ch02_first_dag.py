from helpers import run_dag


def test_ch02_runs_and_all_tasks_succeed():
    dr, states = run_dag("ch02_first_dag")
    assert str(dr.state) == "success"
    assert states == {"print_date": "success", "say_hello": "success", "done": "success"}
