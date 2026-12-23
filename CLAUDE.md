# YouTube Music Data Pipeline

## What this project is

A portfolio data engineering project. It pulls YouTube data on music videos every day, keeps a history of how view counts change, and answers:

1. Which artists have the most popular music videos, all time and right now?
2. Which genres dominate views, likes, and the daily Music chart?
3. Which videos are growing fastest (daily view velocity)?
4. What do the most popular videos have in common (length, age, upload timing)?

Reference project (structure and teaching value only, don't copy its row-by-row upsert logic):
https://github.com/Morobang/youtube-data-pipeline

The owner (Tyler) is a marketing analytics consultant who knows SQL, dbt, and warehouse concepts well, and is building hands-on data engineering skills (Docker, Airflow, Python ELT, testing, CI). Explain DE-specific decisions briefly as you go. Skip explaining SQL or dbt basics.

## Stack

- Python 3.11 for extraction
- YouTube Data API v3 (source)
- PostgreSQL (warehouse) in Docker
- Apache Airflow (orchestration) in Docker via docker-compose. Use LocalExecutor, not Celery, to keep RAM low (dev machine is an Intel MacBook)
- dbt-core + dbt-postgres for all transformations (silver and gold layers)
- Soda Core (soda-core-postgres) for data quality gates
- pytest for unit and integration tests
- GitHub Actions for CI (lint, tests, dbt build against a throwaway Postgres service)

Local Python environment: a project-local virtualenv at `.venv` built with Python 3.11 (`python3.11 -m venv .venv`), listed in `.gitignore`. Use it for the smoke test script, pytest, and dbt. Never install into the global Python or reuse another project's environment. Airflow and Postgres run in Docker, not in `.venv`.

Pin versions in requirements files. Prefer a recent stable Airflow 2.x or 3.x; pick one, state why, and keep imports consistent with it.

## Data sources

### 1. Artist channels (seed list)
- `seeds/artists.csv` with columns: `artist_name, channel_handle, primary_genre`
- Start with about 30 artists across 6 to 8 genres (pop, hip hop, R&B, rock, Latin, K-pop, country, electronic). Genre is hand-tagged in the seed because the API has no clean genre field.
- Also capture `topicDetails.topicCategories` from the API (Wikipedia URLs like `.../Hip_hop_music`) as a secondary, API-derived genre signal, and compare it to the hand tags in a mart.
- Flow: `channels.list` (forHandle, parts: snippet, statistics, contentDetails, topicDetails) to get the uploads playlist, then `playlistItems.list` to page through video IDs, then `videos.list` in batches of 50 (parts: snippet, contentDetails, statistics, topicDetails).

### 2. Daily Music chart
- `videos.list?chart=mostPopular&videoCategoryId=10&regionCode=<region>&maxResults=50` (page to 200 if available)
- Regions (decided 2026-12-22): US, GB, MX, BR, KR, JP, IN, NG, DE, FR, configurable via `CHART_REGIONS`. 1 unit per region per day.
- Store rank (position in that region's response), region code, and snapshot date.
- **Verified (Phase 1):** the endpoint still returns Music results after the July 2025 Trending page retirement, but only 30 videos per region (no second page).

### Quota rules
- Daily quota is 10,000 units. channels.list, playlistItems.list, and videos.list cost 1 unit per call. `search.list` costs 100: never use it.
- Log units used per run. Add a cap so a run stops before blowing the quota.
- Retry with exponential backoff on 403 quotaExceeded / 5xx, and fail the task cleanly.

## Architecture

Medallion layers in Postgres:

**Bronze (raw, append-only, loaded by Python):**
- `bronze.raw_channels(channel_id, extracted_at, run_id, payload jsonb)`
- `bronze.raw_videos(video_id, extracted_at, run_id, source, payload jsonb)` where source is `artist_uploads` or `music_chart`
- `bronze.raw_chart_entries(snapshot_date, region_code, rank, video_id, extracted_at, run_id)`
- Never update or delete in bronze. Each run appends a new snapshot. This is the key fix over the reference repo, which overwrote stats and lost history.
- Load in bulk (`COPY` or `execute_values`), not row by row. Loads must be idempotent: rerunning the same date must not create duplicates (delete-then-insert by run date, or a unique key on (video_id, snapshot_date)).

**Silver (dbt staging + intermediate):**
- `stg_youtube__channels`, `stg_youtube__videos`, `stg_youtube__chart_entries`: parse JSON, cast types, parse ISO 8601 durations to seconds, flag Shorts (duration <= 60s), dedupe to one row per video per day.
- `int_video_daily_stats`: one row per video per day with views, likes, comments, and day-over-day deltas.

**Gold (dbt marts):**
- `dim_artist`, `dim_video`
- `fct_video_daily_snapshot` (incremental)
- `fct_chart_appearance`
- `mart_artist_popularity`: total views, top video, median views per video, 7 and 30 day view growth, chart days
- `mart_genre_popularity`: same rollups by genre, plus hand tag vs API topic agreement
- `mart_video_velocity`: fastest-growing videos over trailing 7 days

dbt tests: unique and not_null on keys, relationships between facts and dims, accepted_values on source and genre, and a custom test that likes and comments never exceed views.

## Orchestration (Airflow)

One main daily DAG (or a small chain of DAGs, your call, explain it):
1. `extract_artist_channels` and `extract_music_chart` (parallel)
2. `load_bronze`
3. `soda_check_bronze` (row counts above threshold, no null IDs, no duplicate (video_id, snapshot_date))
4. `dbt_build` (BashOperator running `dbt build` inside the Airflow container is fine)
5. `soda_check_gold` (halts the run on failure)

Schedule daily in America/Los_Angeles. `catchup=False`. Pass API key via Airflow connection or env var, never hardcoded.

## Repo layout (target)

```
dags/                 Airflow DAGs
src/youtube_pipeline/ extraction + loading package (importable, testable outside Airflow)
dbt/                  dbt project (models/staging, intermediate, marts; seeds/artists.csv)
soda/                 Soda configuration + checks
tests/unit/           pure Python tests (parsing, batching, pagination with mocked API)
tests/integration/    tests against a real Postgres container
docker/               Dockerfile, init scripts
.github/workflows/    CI
docker-compose.yaml
.env.example
README.md             architecture diagram (Mermaid), setup, findings
```

Keep extraction logic in `src/` as plain functions, with Airflow tasks as thin wrappers. That makes it testable without Airflow.

## Build phases

Work one phase at a time. At the end of each phase: run it, show Tyler the result, commit with a clear message, and wait for his go-ahead before the next phase.

1. **Scaffold + API smoke test.** Create a project virtualenv with `python3.11 -m venv .venv` (check `python3.11` exists first; if not, tell Tyler to run `brew install python@3.11`), install dev dependencies into it, and add `.vscode/settings.json` with `"python.defaultInterpreterPath": "${workspaceFolder}/.venv/bin/python"` so VS Code uses it instead of another project's interpreter. Then: repo layout, `.env.example`, `.gitignore`, a standalone script that pulls one artist channel and the Music chart and prints counts and quota used. Confirm the chart endpoint works.
2. **Docker + Postgres + Airflow up.** docker-compose with LocalExecutor, Airflow UI on localhost:8080, Postgres reachable. Check memory use and report it.
3. **Extract + bronze load.** Full seed list, bulk idempotent loads, quota logging. Run twice on the same day and prove no duplicates.
4. **dbt silver + gold.** All models and tests passing via `dbt build`.
5. **Soda gates + full DAG.** End-to-end run in Airflow, including a deliberately failing check to prove the gate halts the run.
6. **Tests + CI.** pytest suites and a GitHub Actions workflow that runs lint, unit tests, and dbt build against a Postgres service container.
7. **Findings.** After a week or more of daily snapshots, write SQL answering the four questions above and summarize them in the README.

## Rules

- Always use the project's `.venv` for local Python (scripts, pytest, dbt). Never install packages globally or into another project's environment. Airflow and Postgres run in Docker, not in `.venv`.
- `.gitignore` must include `.venv/`, `.env`, `__pycache__/`, `dbt/target/`, `dbt/logs/`, and `data/`.
- Never commit `.env`, API keys, or data files. Never print the API key in logs.
- Don't ask Tyler to paste his API key into chat; he'll put it in `.env` himself.
- Prefer simple and readable over clever. This is a portfolio piece people will read.
- When something fails, read the actual logs (Airflow task logs, `docker compose logs`) before guessing.
- Ask before adding a new major dependency or changing the stack.
