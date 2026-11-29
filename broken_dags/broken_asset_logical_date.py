# Deliberately broken: an Asset-triggered run has no logical_date, so ctx["logical_date"] raises KeyError.
from datetime import datetime

from airflow.sdk import Asset, dag, get_current_context, task

ASSET = Asset("file:///tmp/broken_asset_logical_date/report.csv")


@dag(schedule=[ASSET], start_date=datetime(2025, 1, 1), catchup=False)
def broken_asset_logical_date():
    @task
    def read_context() -> str:
        ctx = get_current_context()
        return str(ctx["logical_date"])

    read_context()


broken_asset_logical_date()
