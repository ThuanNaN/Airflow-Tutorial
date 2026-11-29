from helpers import run_dag


def test_ch04_branching_join_and_short_circuit():
    dr, states = run_dag("ch04_branching")
    assert str(dr.state) == "success"
    # branch picks exactly one path; the other is skipped; the join still runs
    assert states["choose"] == "success"
    assert states["branch_big"] == "success"
    assert states["branch_small"] == "skipped"
    assert states["join"] == "success"  # trigger_rule none_failed_min_one_success
    assert states["after_join"] == "success"
    # short_circuit with a falsy return skips everything downstream
    assert states["only_if_data"] == "success"
    assert states["load"] == "skipped"
    assert states["notify"] == "skipped"
    assert not [t for t in states if "__" in t]
