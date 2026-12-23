"""Weekly snapshot of the 50 seed channels' stats (1 quota unit), then gates and dbt.

    refresh_channels -> soda_check_bronze -> dbt_build -> soda_check_gold

Each run adds one row per channel to fct_channel_snapshot, building a history of
subscribers and views over time.
"""

import pendulum
from airflow.sdk import Param, dag, task

from pipeline_steps import dbt_build, soda_gate


@dag(
    schedule="0 6 * * 1",  # Mondays 06:00 Pacific
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Los_Angeles"),
    catchup=False,
    max_active_runs=1,
    tags=["youtube"],
    params={
        "expected_channels": Param(50, type="integer", description="Seed channels the quality checks expect"),
    },
)
def youtube_channel_refresh():
    @task
    def refresh_channels(run_id=None) -> None:
        from youtube_pipeline.__main__ import main

        if main(["refresh-channels", "--run-id", run_id]) != 0:
            raise RuntimeError("Channel refresh failed; see the log above for the API error.")

    (
        refresh_channels()
        >> soda_gate("soda_check_bronze", "warehouse_bronze", "checks/bronze.yml")
        >> dbt_build()
        >> soda_gate("soda_check_gold", "warehouse_gold", "checks/gold.yml")
    )


youtube_channel_refresh()
