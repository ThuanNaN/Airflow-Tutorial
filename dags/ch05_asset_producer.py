from datetime import datetime

from airflow.sdk import Asset, dag, task

DAILY_REPORT = Asset("file:///tmp/ch05/daily_report.csv")


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch05"])
def ch05_asset_producer():
    # Finishing successfully emits an asset event for DAILY_REPORT.
    @task(outlets=[DAILY_REPORT])
    def write_report() -> None:
        print("report written")

    write_report()


ch05_asset_producer()
