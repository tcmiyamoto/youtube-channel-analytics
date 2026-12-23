"""Task builders shared by the YouTube DAGs: Soda quality gates and dbt build.

The heavy lifting lives elsewhere (src/youtube_pipeline, dbt/, soda/). These are thin
wrappers that run those tools inside the Airflow container.
"""

from airflow.providers.standard.operators.bash import BashOperator

SODA = "/home/airflow/soda-venv/bin/soda"
DBT = "/home/airflow/dbt-venv/bin/dbt"
SODA_DIR = "/opt/airflow/soda"
DBT_DIR = "/opt/airflow/dbt"


def soda_gate(task_id: str, data_source: str, checks_file: str) -> BashOperator:
    """Run a Soda scan; fail the task (and halt the run) if any check fails.

    soda scan exits 0 = all passed, 1 = warnings only, 2 = failures, 3 = error.
    Warnings are allowed through; failures and errors stop the run.
    """
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"cd {SODA_DIR} && "
            f"{SODA} scan -d {data_source} -c configuration.yml "
            "-v EXPECTED_CHANNELS={{ params.expected_channels }} "
            f"{checks_file}; "
            'rc=$?; echo "soda exit code: $rc"; [ "$rc" -le 1 ]'
        ),
    )


def dbt_build() -> BashOperator:
    """Build and test every dbt model. dbt exits non-zero if any model or error-level test fails."""
    return BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )
