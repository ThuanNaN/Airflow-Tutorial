from helpers import run_dag, xcoms


def test_ch03_taskflow_and_xcom():
    dr, states = run_dag("ch03_taskflow_xcom")
    assert str(dr.state) == "success"
    assert set(states.values()) == {"success"}
    # a @task is called exactly once each: no "name__1" duplicates
    assert not [t for t in states if "__" in t]
    assert set(states) == {"extract", "summarize", "bash_emit", "report"}

    x = xcoms("ch03_taskflow_xcom", dr.run_id)  # values come back already deserialized
    # multiple_outputs=True: separate keys (plus the return_value dict)
    assert x[("extract", "total")] == 60
    assert x[("extract", "count")] == 3
    assert x[("extract", "return_value")] == {"total": 60, "count": 3}
    # plain return value is the XCom "return_value"
    assert x[("summarize", "return_value")] == 20.0
    # BashOperator pushes the LAST stdout line only
    assert x[("bash_emit", "return_value")] == "last line"
