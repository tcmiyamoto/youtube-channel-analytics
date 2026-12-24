# Runbook

How to run, check, and recover the pipeline. All Python commands use the project's `.venv`.

## First-time setup

### Get an API key

1. In the [Google Cloud Console](https://console.cloud.google.com/), create a project.
2. APIs & Services → Library → enable **YouTube Data API v3**.
3. APIs & Services → Credentials → Create credentials → API key. Restrict it to the
   YouTube Data API v3.
4. Put it in `.env` as `YOUTUBE_API_KEY=...`. Never commit `.env` or paste the key anywhere.

### Install and start

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt -e .
cp .env.example .env          # fill in the key, passwords, and secrets (instructions in the file)
docker compose up -d --build
docker compose ps             # every service should say "healthy"
```

## Running the backfill

```bash
.venv/bin/python -m youtube_pipeline backfill               # default budget: 9,000 units
.venv/bin/python -m youtube_pipeline backfill --budget 500  # smaller budget
.venv/bin/python -m youtube_pipeline backfill --max-pages 5 # stop after 5 pages (testing)
```

Run it once a day until `status` shows every channel `done`. A run takes about 15–20 minutes
at full budget, and the machine has to stay awake for it (the screen can turn off).

If quota was already used earlier the same day, lower `--budget` to what's left. If you
guess too high, nothing breaks: the run stops cleanly when YouTube says the quota is gone.

## Running in Airflow

Two DAGs, both created paused (unpause them in the UI at http://localhost:8080):

| DAG | Schedule | Steps |
|---|---|---|
| `youtube_backfill` | Daily 00:30 Pacific (just after the quota resets) | `extract_and_load_batch` → `soda_check_bronze` → `dbt_build` → `soda_check_gold` |
| `youtube_channel_refresh` | Mondays 06:00 Pacific | `refresh_channels` (1 unit) → same three steps |

Both take parameters when triggered by hand (Trigger DAG → configuration):
`budget` (backfill only) caps quota units for that run, and `expected_channels` sets what
the quality checks expect (normally 50).

The Soda gates halt the run: if `soda_check_bronze` fails, `dbt_build` never runs, so bad
raw data never reaches gold. Soda warnings are allowed through; failures are not. Check
definitions are in `soda/checks/`.

Run the same steps by hand inside the container:

```bash
docker compose exec airflow-scheduler bash -c 'cd /opt/airflow/soda && /home/airflow/soda-venv/bin/soda scan -d warehouse_gold -c configuration.yml -v EXPECTED_CHANNELS=50 checks/gold.yml'
docker compose exec airflow-scheduler /home/airflow/dbt-venv/bin/dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
```

## Daily operation (after the backfill)

Both DAGs run unattended once unpaused (they were unpaused on 2026-12-23):

| DAG | When | What | Quota |
|---|---|---|---|
| `youtube_backfill` | daily 00:30 Pacific | channel snapshot, then new uploads, new Shorts labels, and stats for videos under 30 days old | about 200 units |
| `youtube_channel_refresh` | Mondays 06:00 Pacific | channel snapshot only | 1 unit |

Runs need the Mac awake and Docker running at those times. A missed day is fine: the next run
finds every upload since the last one (it walks each playlist until it reaches a known video),
though that day's stats reading for recent videos is skipped.

`INCREMENTAL_STATS_DAYS` (default 30) sets how far back the daily stats refresh reaches.

## Checking progress

```bash
.venv/bin/python -m youtube_pipeline status
```

Shows each channel's status, pages done, videos stored, the channel's own `videoCount`, and
coverage.

Useful SQL (connect to `localhost:5433` with the credentials in `.env`):

```sql
-- every run: quota used, pages, why it stopped
select run_id, started_at, quota_units, quota_cap, pages, videos_inserted, stop_reason
from bronze.backfill_runs order by started_at;

-- quota used today (Pacific)
select sum(quota_units) from bronze.backfill_runs
where (started_at at time zone 'America/Los_Angeles')::date = (now() at time zone 'America/Los_Angeles')::date;

-- integrity: these two numbers must match
select count(*), count(distinct video_id) from bronze.raw_videos;
```

Logs for a manual run go to the terminal. Airflow task logs (Phase 5) are in the Airflow
UI, and in `logs/` on disk.

## Recovering

| Situation | What to do |
|---|---|
| Run stopped with `budget` or `youtube_daily_quota` | Nothing. Run again after midnight Pacific. |
| A Soda gate failed in Airflow | Open the task log: each failing check is listed by name with its measured value. Fix the data or the check, then clear the task to rerun from there. |
| Run was killed, or the laptop slept | Run again. It redoes the one page that was in flight. |
| Run stopped with `error` | Read the log line starting `YouTube API failure:`. 400 or 403 errors that aren't quota usually mean a bad key or a channel ID that no longer exists. Then rerun. |
| "API key is empty" | `YOUTUBE_API_KEY` is missing from `.env`. |
| Can't connect to Postgres | `docker compose ps`; if the warehouse is down, `docker compose up -d`. Check `docker compose logs warehouse`. |
| Port 8080 or 5433 already in use | Another Docker project is running. Stop it, or change `AIRFLOW_PORT` / `WAREHOUSE_PORT` in `.env`. |

## Starting a fresh backfill

Set a new `BACKFILL_ID` in `.env` (for example `2027-06`) and run `backfill`. The new pass
gets its own progress rows and its own video rows; the old pass stays untouched. Don't
delete rows from `bronze` to "restart".

## Running the tests

```bash
.venv/bin/ruff check .               # lint
.venv/bin/pytest tests/unit          # pure Python, under a second
.venv/bin/pytest tests/integration   # needs the warehouse container; uses a separate warehouse_test database
```

To rehearse CI's dbt job locally, load synthetic data into a scratch database and build:

```bash
docker compose exec warehouse psql -U warehouse -c "create database warehouse_ci_test"
WAREHOUSE_DB=warehouse_ci_test .venv/bin/python tests/sample_data.py
WAREHOUSE_DB=warehouse_ci_test scripts/dbt build
docker compose exec warehouse psql -U warehouse -c "drop database warehouse_ci_test"
```

CI (`.github/workflows/ci.yml`) runs all of this on every push, with no API key and no real data.

## Stopping and cleaning up

```bash
docker compose down       # stop everything; data is kept in Docker volumes
docker compose down -v    # stop and DELETE all warehouse and Airflow data
```

Landing files under `data/landing/` are safe to delete once their pages are in bronze. The
backfill pages take roughly 1–2 GB.
