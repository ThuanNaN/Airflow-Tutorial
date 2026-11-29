from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch03"])
def ch03_taskflow_xcom():
    # multiple_outputs=True: every dict key becomes its own XCom key,
    # and the whole dict is still stored under "return_value".
    @task(multiple_outputs=True)
    def extract() -> dict:
        values = [10, 20, 30]
        return {"total": sum(values), "count": len(values)}

    # A plain return value is stored as the XCom "return_value".
    @task
    def summarize(total: int, count: int) -> float:
        return total / count

    # BashOperator stores only the LAST line of stdout as its XCom.
    bash_emit = BashOperator(task_id="bash_emit", bash_command="echo first line; echo last line")

    @task
    def report(average: float, bash_last: str) -> None:
        print(f"average={average} bash_last={bash_last}")

    # each @task function is called exactly once; calling it twice would
    # create a second task named "<name>__1"
    data = extract()
    avg = summarize(data["total"], data["count"])
    report(avg, bash_emit.output)


ch03_taskflow_xcom()
