from helpers import run_dag, xcom_values


def test_ch03_taskflow_and_xcom():
    dr, states = run_dag("ch03_taskflow_xcom")
    assert str(dr.state) == "success"
    assert set(states.values()) == {"success"}
    # a @task is called exactly once each: no "name__1" duplicates
    assert not [t for t in states if "__" in t]
    assert set(states) == {"extract", "summarize", "bash_emit", "report"}

    # multiple_outputs=True: separate keys (plus the return_value dict)
    ex = xcom_values(dr, "extract", ("total", "count", "return_value"))
    assert ex == {"total": 60, "count": 3, "return_value": {"total": 60, "count": 3}}
    # plain return value is the XCom "return_value"
    assert xcom_values(dr, "summarize")["return_value"] == 20.0
    # BashOperator pushes the LAST stdout line only
    assert xcom_values(dr, "bash_emit")["return_value"] == "last line"
