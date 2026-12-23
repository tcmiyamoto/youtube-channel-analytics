"""Manual-only DAG that proves Airflow can reach the warehouse Postgres.

Uses the `warehouse` connection, defined by the AIRFLOW_CONN_WAREHOUSE env var
in docker-compose.yaml (credentials never live in the Airflow UI).
"""

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag


@dag(
    schedule=None,  # trigger by hand from the UI or CLI
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Los_Angeles"),
    catchup=False,
    tags=["ops"],
)
def warehouse_healthcheck():
    SQLExecuteQueryOperator(
        task_id="select_version_and_schemas",
        conn_id="warehouse",
        sql="""
            select version() as postgres_version,
                   (select string_agg(schema_name, ', ' order by schema_name)
                      from information_schema.schemata
                     where schema_name not like 'pg_%'
                       and schema_name <> 'information_schema') as schemas
        """,
        show_return_value_in_logs=True,
    )


warehouse_healthcheck()
