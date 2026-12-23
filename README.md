# YouTube Music Data Pipeline

Daily ELT pipeline that snapshots YouTube music video stats into a Postgres medallion
warehouse (bronze → silver → gold) using Python, Airflow, dbt, and Soda.

Status: Phase 2 (Docker, Postgres, Airflow running locally). Architecture diagram, setup, and findings to come.

## Quick start (Phase 1)

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
cp .env.example .env   # then add your YOUTUBE_API_KEY
.venv/bin/python scripts/smoke_test.py
```

## Local stack (Phase 2)

Airflow 3.4 (LocalExecutor) and two Postgres 16 containers: one for Airflow's metadata,
one for the warehouse.

```bash
cp .env.example .env          # fill in passwords and secrets (see comments in the file)
docker compose up -d --build  # first run builds the Airflow image
docker compose ps             # all services should be "healthy"
```

| What | Where |
|---|---|
| Airflow UI | http://localhost:8080 (login: `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env`) |
| Warehouse Postgres | `localhost:5433`, database/user/password from `.env` |

Stop with `docker compose down` (data is kept). `docker compose down -v` also deletes the data.
