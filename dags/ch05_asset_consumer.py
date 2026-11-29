from datetime import datetime

from airflow.sdk import Asset, dag, get_current_context, task

DAILY_REPORT = Asset("file:///tmp/ch05/daily_report.csv")


# Scheduled by data, not by time: runs whenever DAILY_REPORT is updated.
@dag(schedule=[DAILY_REPORT], start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch05"])
def ch05_asset_consumer():
    @task
    def read_context() -> dict:
        ctx = get_current_context()
        # An asset-triggered run has no logical_date: the key is absent from
        # the context (ctx["logical_date"] raises KeyError), so use .get().
        return {
            "logical_date": ctx.get("logical_date"),
            "logical_date_in_context": "logical_date" in ctx,
            "dag_run_logical_date": ctx["dag_run"].logical_date,
            "run_type": ctx["dag_run"].run_type.value,
        }

    read_context()


ch05_asset_consumer()
