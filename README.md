# YouTube Top Channels Analytics

A data engineering portfolio project. It backfills the full video catalogs of YouTube's
50 most-subscribed channels (TV networks and news excluded) into a Postgres warehouse,
models them with dbt, and gates them with data quality checks, all orchestrated by Airflow
in Docker.

The interesting engineering problem: the full pull is about **275,000 videos and 11,000 API
quota units**, more than the API allows in a day (10,000). So the extract is built as a
**resumable, quota-aware, idempotent backfill** that stops cleanly when its budget runs out
and picks up exactly where it left off the next day, even after a crash.

## Questions it answers

1. Which kinds of channels (creator, kids, music label, artist, sports...) dominate subscribers vs views?
2. Shorts vs long-form: how much output and how many views come from each?
3. What do the top-performing videos have in common (length, title, tags, upload timing)?
4. Does upload cadence relate to views per video?
5. How do lifetime views relate to video age?
6. How does engagement (likes and comments per view) differ by channel type, language, and country?

Findings will be written up here once the models are built (Phase 7).

## Architecture

```mermaid
flowchart LR
    API[YouTube Data API v3] -->|channels / playlistItems / videos| EXT[Python backfill<br/>src/youtube_pipeline]
    SEED[seed_channels.csv<br/>50 seed channels] --> EXT
    EXT -->|JSONL| LAND[(Landing zone<br/>data/landing)]
    LAND --> BRONZE[(Bronze<br/>raw jsonb)]
    EXT <-->|checkpoint| PROG[(backfill_progress)]
    BRONZE --> SILVER[(Silver<br/>dbt staging)]
    SILVER --> GOLD[(Gold<br/>dbt marts)]
    GOLD --> SODA{Soda checks}
    subgraph Postgres warehouse
        BRONZE
        PROG
        SILVER
        GOLD
    end
    AF[Airflow 3<br/>LocalExecutor] -. orchestrates .-> EXT
    AF -. orchestrates .-> SILVER
    AF -. orchestrates .-> SODA
```

| Layer | What it holds | Built by |
|---|---|---|
| Landing | Raw API responses as JSON-lines files | Python |
| Bronze | Raw payloads (`jsonb`), append-only, plus backfill checkpoints and a run audit log | Python |
| Silver | Parsed, typed, deduplicated tables | dbt |
| Gold | Dimensions, facts, and analysis marts | dbt |

More detail: [docs/architecture.md](docs/architecture.md).

## Stack

Python 3.11 · YouTube Data API v3 · PostgreSQL 16 · Apache Airflow 3.4 (LocalExecutor) ·
dbt-core 1.12 · Soda Core · pytest · GitHub Actions · Docker Compose

## Quick start

Requires Docker Desktop, Python 3.11, and a YouTube Data API key
([how to get one](docs/runbook.md#get-an-api-key)).

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt -e .
cp .env.example .env              # add your API key and generate passwords (see comments in the file)
docker compose up -d --build      # Airflow + Postgres; first run builds the image
.venv/bin/python -m youtube_pipeline backfill   # resumes from where the last run stopped
.venv/bin/python -m youtube_pipeline status     # per-channel progress and coverage
```

| Service | Where |
|---|---|
| Airflow UI | http://localhost:8080 (login from `.env`) |
| Warehouse Postgres | `localhost:5433` (credentials from `.env`) |

Day-to-day operation and recovery: [docs/runbook.md](docs/runbook.md).

## dbt models

```bash
scripts/dbt build    # seeds, models, and tests (warehouse credentials loaded from .env)
```

| Layer | Schema | Models |
|---|---|---|
| Staging | `silver` | `stg_youtube__videos`, `stg_youtube__channels`, `stg_youtube__backfill_progress`; seeds `seed_channels`, `seed_video_categories` |
| Intermediate | `silver` | `int_videos__features` (format, duration bucket, timing, age, title features) |
| Star schema | `gold` | `dim_channel`, `dim_video`, `fct_video`, `fct_channel_snapshot` (incremental) |
| Analysis marts | `gold` | `mart_channel_overview`, `mart_shorts_vs_long`, `mart_video_success_factors`, `mart_upload_cadence`, `mart_video_lifecycle`, `mart_engagement` (one per question) |

## Documentation

| Doc | What's in it |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Components, data flow, and why each design choice was made |
| [docs/backfill.md](docs/backfill.md) | How the resumable backfill works, its failure modes, and how resume was tested |
| [docs/data-sources.md](docs/data-sources.md) | How the 50 channels were chosen, API endpoints and quota costs, known API quirks |
| [docs/runbook.md](docs/runbook.md) | Commands for running, monitoring, and recovering the pipeline |

## Repo layout

```
dags/                 Airflow DAGs (thin wrappers around src/)
src/youtube_pipeline/ extraction and loading package, testable without Airflow
dbt/                  dbt project (staging, intermediate, marts; seeds/seed_channels.csv)
soda/                 Soda data quality checks
tests/                unit tests (mocked API) and integration tests (real Postgres)
docker/               Airflow Dockerfile and warehouse init scripts
docs/                 project documentation
scripts/              helper scripts (dbt wrapper, API smoke test)
```

## Status

| Phase | | |
|---|---|---|
| 1 | Scaffold + API smoke test | ✅ |
| 2 | Docker + Postgres + Airflow | ✅ |
| 3 | Channel seed + resumable backfill + bronze | ✅ 275,590 videos, 50/50 channels, 2 days (11k units) |
| 4 | dbt silver + gold models and tests | ✅ 16 models, 50 tests (rebuilt as the backfill completes) |
| 5 | Soda quality gates + Airflow DAGs | ✅ 2 DAGs, 19 Soda checks; failing gate halts the run |
| 6 | pytest suites + GitHub Actions CI | ✅ 37 tests (30 unit, 7 Postgres); CI runs lint, tests, dbt build on synthetic data |
| 7 | Findings | |

The project began as a daily music-video tracker (phases 1–4 of that version are in the git
history) and was re-scoped to platform-wide channel analytics. Its warehouse objects were
kept in `legacy_music_*` schemas rather than deleted.
