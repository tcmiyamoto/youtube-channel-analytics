# docker/

- `Dockerfile`: the Airflow image (official `apache/airflow` + `requirements-airflow.txt`).
- `requirements-airflow.txt`: extra Python packages for DAG tasks, pinned.
- `warehouse-init/`: SQL run once when the warehouse Postgres volume is first created.
  To rerun it, remove the volume: `docker compose down -v` (this deletes warehouse data).
