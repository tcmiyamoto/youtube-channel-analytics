"""Daily pipeline for the 50 seed channels: extract, then quality gates and dbt.

    extract_and_load_batch -> soda_check_bronze -> dbt_build -> soda_check_gold

Until the one-time backfill is finished, each run spends up to `budget` quota units,
picks up where the last run stopped, and exits successfully when the budget runs out
(see docs/backfill.md). After that, each run is a daily top-up of about 200 units: new
uploads, their Shorts labels, and fresh stats for videos under 30 days old
(src/youtube_pipeline/incremental.py).

Scheduled at 00:30 Pacific, just after the daily quota resets at midnight Pacific.
"""

import pendulum
from airflow.sdk import Param, dag, task
from pipeline_steps import dbt_build, soda_gate


@dag(
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Los_Angeles"),
    catchup=False,
    max_active_runs=1,  # two runs at once would race for the same checkpoints and quota
    tags=["youtube"],
    params={
        "budget": Param(9000, type="integer", minimum=3, description="Quota units this run may use"),
        "expected_channels": Param(50, type="integer", description="Seed channels the quality checks expect"),
    },
)
def youtube_backfill():
    @task
    def extract_and_load_batch(params=None, run_id=None) -> None:
        from youtube_pipeline.__main__ import main

        exit_code = main(["backfill", "--budget", str(params["budget"]), "--run-id", run_id])
        if exit_code != 0:
            raise RuntimeError("Backfill run failed; see the log above for the API error.")

    (
        extract_and_load_batch()
        >> soda_gate("soda_check_bronze", "warehouse_bronze", "checks/bronze.yml")
        >> dbt_build()
        >> soda_gate("soda_check_gold", "warehouse_gold", "checks/gold.yml")
    )


youtube_backfill()
