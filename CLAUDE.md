# YouTube Top Channels Analytics Pipeline

## What this project is

A portfolio data engineering project. It backfills the full video catalogs of YouTube's 50 most-subscribed channels (TV networks and news removed) into a Postgres warehouse, models them with dbt, and answers:

1. Which kinds of channels (creator, kids, music label, artist, sports...) dominate subscribers vs views? How do views per video and views per subscriber compare?
2. Shorts vs long-form: how much of each channel's output and views come from Shorts, and how does that differ by channel type?
3. What do the top-performing videos have in common (duration, title features, tags, upload day and hour)?
4. Does upload cadence relate to performance? Do channels that post more get more views per video, or fewer?
5. Lifecycle: how do lifetime views relate to video age (older videos have had longer to accumulate)?
6. Engagement: likes and comments per view by channel type, language, and country.

This is a **one-time backfill, then a daily incremental top-up** (decided 2026-12-23): new uploads, their Shorts labels, and daily stats for videos under 30 days old, about 200 units a day. The data engineering focus is a resumable, quota-aware, idempotent backfill that spans several days, and is then modeled and quality-gated.

Reference project (structure and teaching value only, don't copy its row-by-row upsert logic):
https://github.com/Morobang/youtube-data-pipeline

The owner (Tyler) is a marketing analytics consultant who knows SQL, dbt, and warehouse concepts well, and is building hands-on data engineering skills (Docker, Airflow, Python ELT, testing, CI). Explain DE-specific decisions briefly as you go. Skip explaining SQL or dbt basics.

## Stack

- Python 3.11 for extraction
- YouTube Data API v3 (source)
- PostgreSQL (warehouse) in Docker
- Apache Airflow 3.4.1 (orchestration) in Docker via docker-compose. LocalExecutor, not Celery, to keep RAM low (dev machine is an Intel MacBook)
- dbt-core + dbt-postgres for all transformations (silver and gold layers)
- Soda Core (soda-core-postgres) for data quality gates
- pytest for unit and integration tests
- GitHub Actions for CI (lint, tests, dbt build against a throwaway Postgres service)

Local Python environment: a project-local virtualenv at `.venv` built with Python 3.11 (`python3.11 -m venv .venv`), listed in `.gitignore`. Use it for scripts, pytest, and dbt. Never install into the global Python or reuse another project's environment. Airflow and Postgres run in Docker, not in `.venv`.

Pin versions in requirements files.

## Data source

### Channel seed
- `dbt/seeds/seed_channels.csv` with columns: `rank, channel_id, channel_name, channel_type, primary_language, country`
- Source: Wikipedia "List of most-subscribed YouTube channels" (snapshot taken December 2026). Take the top 50 after removing **TV networks and news channels** (e.g. SET India, Sony SAB, Zee TV, Colors TV, Aaj Tak, ARY Digital, HAR PAL GEO, WWE), and backfill from the rest of the list until there are 50.
- `channel_type` is hand-tagged, because the API has no clean category for a channel. Accepted values: `creator, kids, music_label, music_artist, sports, how_to, film, faith, gaming`. Adjust the list once, in the seed and in the accepted_values test together.
- Look channels up by **channel ID**, not handle. IDs are stable, and one `channels.list` call takes 50 of them.

### Flow
1. `channels.list?id=<up to 50 ids>` (parts: snippet, statistics, contentDetails, topicDetails, brandingSettings): **1 unit for all 50**. Gives the uploads playlist ID and the channel totals (subscriberCount, viewCount, videoCount).
2. `playlistItems.list` on each uploads playlist, 50 per page, to collect video IDs.
3. `videos.list` in batches of 50 (parts: snippet, contentDetails, statistics, topicDetails).

### Known API limits (verified)
- The uploads playlist only returns the **~20,000 newest videos** per channel. Five seed channels have more than that (T-Series, T-Series Bhakti Sagar, ZAMZAM BROTHERS, Wave Music, Movieclips). Accept the cap, and record coverage (`videos_fetched / channel videoCount`) per channel so the marts can say so.
- An official artist channel's uploads playlist can include merged VEVO videos whose `snippet.channelId` is the VEVO channel. Always credit a video to the channel whose playlist it came from (`seed_channel_id`), not to `snippet.channelId`.
- Live and upcoming streams report duration `P0D` and can show 0 views. Flag them and exclude them from duration and Shorts stats.
- Shorts are not labeled on the video. Each channel has an undocumented Shorts-only playlist (`UUSH` + channel ID minus `UC`), paged with playlistItems.list after the uploads backfill (about 1 unit per 50 Shorts). It is the source of truth; see Decisions for the fallback.

### Quota rules
- Daily quota is 10,000 units. channels.list, playlistItems.list, and videos.list cost 1 unit per call. `search.list` costs 100: never use it.
- Expected full backfill: about 275k videos, about 11,000 units, so **two to three days of quota**.
- Log units used per run. Each run has a budget (default about 9,000, `YOUTUBE_QUOTA_CAP_PER_RUN`), and it stops cleanly before the budget runs out.
- Retry with exponential backoff on 5xx / 429 / rate limits. Fail fast on `quotaExceeded` / `dailyLimitExceeded`, and leave progress saved so the next run resumes.

## Resumable backfill (core DE piece)

- A progress table, `bronze.backfill_progress(channel_id, status, next_page_token, videos_listed, videos_fetched, updated_at)`, where status is `pending | in_progress | done`.
- Each run takes channels in seed rank order. For each channel it pages the uploads playlist from the saved token, fetches video details for that page, lands the page and loads it, then saves the next page token. **The checkpoint is saved after the page is loaded**, so a crash can only redo one page, never skip one.
- When the quota budget is used up, the run stops and exits successfully (it hit its budget; nothing failed). The next run picks up where it left off.
- Video loads are idempotent on `(backfill_id, video_id)`: a redone page inserts nothing new.
- When every channel is `done`, run a reconciliation: videos fetched vs `videoCount`, per channel.

## Architecture

Medallion layers in Postgres:

**Bronze (raw, append-only, loaded by Python):**
- `bronze.raw_channels(snapshot_date, channel_id, extracted_at, run_id, payload jsonb)`, unique on (snapshot_date, channel_id). Written by the backfill and by each weekly refresh.
- `bronze.raw_videos(backfill_id, video_id, seed_channel_id, extracted_at, run_id, payload jsonb)`, unique on (backfill_id, video_id)
- `bronze.backfill_progress` (above), the only bronze table that is updated in place, because it holds pipeline state, not source data
- `bronze.backfill_runs`: audit row per run (units used, pages, videos inserted, stop reason)
- Load in bulk (`execute_values` or `COPY`), not row by row. Raw JSON lands in `data/landing/` as JSONL first, then gets loaded.

**Silver (dbt staging + intermediate):**
- `stg_youtube__channels`, `stg_youtube__videos`: parse JSON, cast types, parse ISO 8601 durations to seconds, flag Shorts and live/upcoming, dedupe to one row per video
- Intermediate models as needed (e.g. title features: length, has number, has emoji, all caps ratio, question mark; upload day of week and hour in UTC; video age at extraction)

**Gold (dbt marts):**
- `dim_channel` (seed attributes + latest API stats), `dim_video`
- `fct_video` (one row per video: stats as of extraction, duration, format, timing, engagement)
- `fct_channel_snapshot` (incremental, one row per channel per snapshot date, for the weekly refresh)
- `mart_channel_overview`: subs, views, videos, views per video, views per subscriber, coverage, by channel and by channel type
- `mart_shorts_vs_long`: share of output and views by format, per channel and channel type
- `mart_video_success_factors`: top decile vs the rest, compared on duration, title features, tags, and timing
- `mart_upload_cadence`: uploads per month vs median views per video
- `mart_video_lifecycle`: views by video age bucket
- `mart_engagement`: likes and comments per view by channel type, language, and country

dbt tests: unique and not_null on keys, relationships between facts and dims, accepted_values on channel_type, the custom test that likes and comments never exceed views (warn above 0 rows, error above 50; real API anomalies exist), and a check that every seed channel has rows.

## Orchestration (Airflow)

Two DAGs:
1. **`youtube_backfill`**: daily in America/Los_Angeles, `catchup=False`. `extract_and_load_batch`, which runs until done or out of budget, then `soda_check_bronze`, then `dbt_build`, then `soda_check_gold`. Once progress shows every channel `done`, the extract task switches to the daily incremental top-up (`src/youtube_pipeline/incremental.py`). Both DAGs were unpaused on 2026-12-23.
2. **`youtube_channel_refresh`**: weekly (decided: build it). One `channels.list` call for all 50 (1 unit), then load, Soda, and dbt build. Optionally re-pull stats for each channel's most recent N videos.

Soda bronze checks: no null IDs, no duplicate (backfill_id, video_id), row count growing or flat run over run. Soda gold checks halt the run on failure. Pass the API key via env var or an Airflow connection, never hardcoded.

## Repo layout (target)

```
dags/                 Airflow DAGs
src/youtube_pipeline/ extraction + loading package (importable, testable outside Airflow)
dbt/                  dbt project (models/staging, intermediate, marts; seeds/seed_channels.csv)
soda/                 Soda configuration + checks
tests/unit/           pure Python tests (parsing, batching, pagination and resume with mocked API)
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

1. **Scaffold + API smoke test.** Done (from the earlier music version of this project).
2. **Docker + Postgres + Airflow up.** Done.
3. **Seed + resumable backfill + bronze.** Write `seed_channels.csv`. Adapt the existing extract and load code for the channel-ID flow, the progress table, and per-run budgets. Prove resume works: run with a small budget, kill the run, rerun, and show no duplicates and no skipped pages. Then start the real backfill.
4. **dbt silver + gold.** Replace the music models with the models above. All models and tests pass via `dbt build`.
5. **Soda gates + DAGs.** Both DAGs run end to end in Airflow, including a deliberately failing check to prove the gate halts the run.
6. **Tests + CI.** pytest suites, including resume logic with a mocked API, and a GitHub Actions workflow that runs lint, unit tests, and dbt build against a Postgres service container.
7. **Findings.** SQL answering the six questions above, summarized in the README with the coverage caveats.

## Decisions (2026-12-22)

- **Shorts classification (revised 2026-12-23):** YouTube's own Shorts playlists decide `is_short`. Where a channel's list is missing or capped, fall back to a date-aware duration rule: ≤60s from the Shorts launch (2020-09-14, var `shorts_launch_date`), ≤180s from 2024-10-15 (vars `shorts_max_seconds`, `shorts_max_seconds_since`). The original plain 180s rule was dropped: it labeled 30k pre-October-2024 videos as Shorts (e.g. MrBeast 389 vs YouTube's 215). `short_label_source` records which method labeled each video; the marts still break out 61–180s.
- **Movieclips:** kept, tagged `film` (with Goldmines and YRF). It is on the list after exclusions; its 20k cap shows in the coverage column.
- **Weekly refresh:** build it. It costs 1 unit a week and gives `fct_channel_snapshot` real incremental history.
- **Repo name:** still `youtube-music-pipeline`; a rename is pending Tyler's confirmation.

## Rules

- Always use the project's `.venv` for local Python (scripts, pytest, dbt). Never install packages globally or into another project's environment. Airflow and Postgres run in Docker, not in `.venv`.
- `.gitignore` must include `.venv/`, `.env`, `__pycache__/`, `dbt/target/`, `dbt/logs/`, and `data/`.
- Never commit `.env`, API keys, or data files. Never print the API key in logs.
- Don't ask Tyler to paste his API key into chat; he'll put it in `.env` himself.
- Prefer simple and readable over clever. This is a portfolio piece people will read.
- When something fails, read the actual logs (Airflow task logs, `docker compose logs`) before guessing.
- Ask before adding a new major dependency or changing the stack.
