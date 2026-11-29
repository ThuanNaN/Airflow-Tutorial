from datetime import datetime

from airflow.sdk import dag, get_current_context, task


# cron expressions use CronTriggerTimetable on Airflow 3: the run is created AT
# the cron time and data_interval_start == data_interval_end == logical_date.
@dag(schedule="0 2 * * *", start_date=datetime(2025, 1, 1), catchup=False, tags=["tutorial", "ch05"])
def ch05_scheduling():
    @task
    def show_times() -> dict:
        ctx = get_current_context()
        # note: never name a task *parameter* "logical_date" (reserved kwarg);
        # read it from the context instead
        return {
            "logical_date": ctx["logical_date"].isoformat(),
            "data_interval_start": ctx["data_interval_start"].isoformat(),
            "data_interval_end": ctx["data_interval_end"].isoformat(),
        }

    show_times()


ch05_scheduling()
