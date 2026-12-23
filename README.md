# YouTube Music Data Pipeline

Daily ELT pipeline that snapshots YouTube music video stats into a Postgres medallion
warehouse (bronze → silver → gold) using Python, Airflow, dbt, and Soda.

Status: Phase 4 (dbt silver + gold models and tests). Architecture diagram, setup, and findings to come.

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

## Extract + bronze load (Phase 3)

```bash
.venv/bin/pip install -r requirements-dev.txt -e .
.venv/bin/python -m youtube_pipeline run            # both extracts, then load (~2.5 min, ~910 quota units)
.venv/bin/python -m youtube_pipeline load --snapshot-date 2026-12-22   # reload a landed date
```

Extracts write JSON-lines files to `data/landing/snapshot_date=YYYY-MM-DD/<source>/`; the load
reads them into `bronze.*` in one transaction. Rerunning a date replaces that date's rows, so it
never creates duplicates. `bronze.extract_runs` logs quota used and row counts for every run.

Seed artists live in `dbt/seeds/artists.csv` (32 artists, 4 per genre).

## dbt models (Phase 4)

```bash
scripts/dbt build        # seeds, models, and tests (credentials loaded from .env)
```

| Layer | Schema | Models |
|---|---|---|
| Silver | `silver` | `stg_youtube__channels`, `stg_youtube__videos`, `stg_youtube__chart_entries`, `int_video_daily_stats`, seeds `artists`, `topic_genre_map` |
| Gold | `gold` | `dim_artist`, `dim_video`, `fct_video_daily_snapshot` (incremental), `fct_chart_appearance`, `mart_artist_popularity`, `mart_genre_popularity`, `mart_video_velocity` |

Growth and velocity columns fill in once two or more daily snapshots exist.
