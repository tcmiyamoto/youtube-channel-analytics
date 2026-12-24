# YouTube Top Channels Analytics

A data engineering portfolio project. It backfills the full video catalogs of YouTube's
50 most-subscribed channels (TV networks and news excluded) into a Postgres warehouse,
models them with dbt, and gates them with data quality checks, all orchestrated by Airflow
in Docker.

The interesting engineering problem: the full pull is about **275,000 videos and 11,000 API
quota units**, more than the API allows in a day (10,000). So the extract is built as a
**resumable, quota-aware, idempotent backfill** that stops cleanly when its budget runs out
and picks up exactly where it left off the next day, even after a crash. Once the backfill is
complete, the same daily job switches to an **incremental top-up** (new uploads, their Shorts
labels, and fresh stats for recent videos) for about 200 units a day.

## Questions it answers

1. Which kinds of channels (creator, kids, music label, artist, sports...) dominate subscribers vs views?
2. Shorts vs long-form: how much output and how many views come from each?
3. What do the top-performing videos have in common (length, title, tags, upload timing)?
4. Does upload cadence relate to views per video?
5. How do lifetime views relate to video age?
6. How does engagement (likes and comments per view) differ by channel type, language, and country?

See [Findings](#findings) below.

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
| Staging | `silver` | `stg_youtube__videos`, `stg_youtube__channels`, `stg_youtube__backfill_progress`, `stg_youtube__shorts_playlist_items`, `stg_youtube__shorts_progress`, `stg_youtube__video_stats`; seeds `seed_channels`, `seed_video_categories` |
| Intermediate | `silver` | `int_videos__features` (format, duration bucket, timing, age, title features) |
| Star schema | `gold` | `dim_channel`, `dim_video`, `fct_video`, `fct_channel_snapshot` and `fct_video_daily_stats` (both incremental) |
| Analysis marts | `gold` | `mart_channel_overview`, `mart_shorts_vs_long`, `mart_video_success_factors`, `mart_upload_cadence`, `mart_video_lifecycle`, `mart_engagement` (one per question) |

## Findings

Data: **275,590 videos** from 50 channels, with stats as of December 22–23, 2026. Each
question has a query in [dbt/analyses/](dbt/analyses/) (`scripts/findings q1_channel_types`).
Charts are rendered from the same queries by `scripts/make_charts.py`; channel types with a
single channel (sports, gaming, how_to) are left out of them.

### 1. Kids channels get the most views per subscriber; creators have the most subscribers

![Lifetime views per subscriber by channel type](docs/images/q1_channel_types.png)

| Channel type | Channels | Views per subscriber | vs. average | Share of subscribers | Share of views |
|---|---|---|---|---|---|
| kids | 9 | **943** | **+45%** | 19.8% | 28.7% |
| music_label | 9 | 873 | +34% | 18.3% | 24.6% |
| film | 3 | 676 | +4% | 4.8% | 5.0% |
| creator | 19 | 507 | −22% | **42.0%** | 32.7% |
| music_artist | 5 | 502 | −23% | 7.6% | 5.9% |
| faith | 2 | 407 | −37% | 3.1% | 1.9% |
| **All 50 channels** | 50 | **651** | | 100% | 100% |

- Each kids-channel subscriber brings 943 lifetime views, 45% above average, consistent with
  children rewatching the same videos. Kids channels have a fifth of the subscribers but over a
  quarter of the views.
- Creators are the opposite: the most subscribers (42%) but a below-average return on each one.
  A big subscriber count is not the same as a big audience.
- The extreme case: Cristiano Ronaldo's channel has 84M subscribers but only 20 views per
  subscriber, the lowest of the 50 (sports has one channel, so it's left out of the chart).

### 2. Shorts are a creator format; music and kids channels still live on long-form

![Shorts share of uploads and views by channel type](docs/images/q2_shorts_by_type.png)

| Channel type | Uploads that are Shorts | Views from Shorts |
|---|---|---|
| creator | 72.6% | **80.6%** |
| sports | 40.1% | 50.3% |
| kids | 22.7% | 10.3% |
| music_label | 18.1% | **1.1%** |
| music_artist | 13.4% | 3.4% |
| film | 9.5% | 3.1% |
| **All 50 channels** | **28.9%** | **32.2%** |

- Creators get four-fifths of their views from Shorts. Music labels post Shorts but get almost
  nothing from them: 18% of uploads, 1% of views.
- **Measuring Shorts correctly mattered.** The API has no Shorts flag, and the common shortcut
  (any video of 3 minutes or less) agreed with YouTube's own labels for only **84%** of videos.
  It would have reported Shorts at 45% of all views instead of 32%, and music labels at 19%
  instead of 1%. This project uses each channel's hidden Shorts playlist instead (YouTube's own
  classification, 1,618 quota units). A date-aware duration rule, kept as a fallback, agrees 96%.

### 3. Top videos look like the rest of their channel

"Top" means the top 10% of views within the video's own channel and format, among videos at least
30 days old, so channel size and the Shorts/long-form gap are taken out.

- Differences in titles, tags and length are small. For long-form, top videos use emoji less
  (2.4% vs 5.1%) and brackets slightly more (66% vs 62%). Top Shorts use hashtags more (66% vs 59%).
- Top long-form videos are slightly less likely to go up on a weekend (19% vs 22%).
- The takeaway: packaging features explain little of what makes a video a channel's hit. Content,
  timing in the news cycle, and the algorithm (none of which the API exposes) matter more.

### 4. Posting more is associated with fewer views per video

![Median views per video by upload-cadence quartile](docs/images/q4_upload_cadence.png)

Each channel's months were split into quartiles by upload count and compared with the same channel's
other months, so big and small channels aren't mixed.

| Format | Quietest quarter of months | Busiest quarter of months | Change |
|---|---|---|---|
| Long-form | 27 uploads, 2.8M median views | 89 uploads, 1.0M median views | **−63%** |
| Shorts | 45 uploads, 2.5M median views | 109 uploads, 1.8M median views | −29% |

- This is an association, not proof that posting more causes fewer views: channels may post more
  filler in busy months, or post more when views are already down.

### 5. Shorts peak within about 3 months; long-form keeps growing for years

![Median lifetime views by video age, Shorts vs long-form](docs/images/q5_video_lifecycle.png)

| Video age | Long-form median views | Shorts median views |
|---|---|---|
| 0–7 days | 59K | 113K |
| 1–3 months | 124K | 441K |
| 3–12 months | 113K | 463K |
| 1–2 years | 145K | 445K |
| 5+ years | 442K | n/a (only Shorts' first months, 2020–21) |

- Shorts get their views fast and then stop. Long-form keeps collecting views: 5+ year-old videos
  have about 3.5 times the median of 1–3 month-old ones.
- This compares different videos at different ages, not the same videos over time. The weekly
  refresh is the start of tracking the same videos.

### 6. Kids channels get the least engagement, partly by law

| Channel type | Likes per 1,000 views | Comments per 1,000 views | Videos with comments off |
|---|---|---|---|
| faith | 73.4 | 59.2 | 0% |
| creator | 22.1 | 0.4 | 2% |
| music_artist | 20.5 | 0.9 | 0% |
| music_label | 8.2 | 0.4 | 0% |
| film | 6.6 | 0.2 | 0% |
| kids | 3.3 | **0.0** | 43% |

- 99.9% of kids-channel videos are marked "made for kids", and YouTube turns comments off on those
  under US children's privacy rules (COPPA). Young viewers also rarely like videos.
- The faith number is almost entirely one Brazilian pastor's channel (185 comments per 1,000 views).
  The same channel puts Portuguese and Brazil at the top of the language and country tables.
  Languages and countries with one or two channels can't support general conclusions.

### Caveats

- **Coverage.** The uploads playlist stops at the newest ~20,000 videos. Five channels are
  incomplete: Movieclips (43% of its videos), T-Series Bhakti Sagar (60%), T-Series (72%),
  ZAMZAM Brothers (84%) and Wave Music (93%). Their oldest videos are missing.
- **Lifetime views depend on age.** Comparisons of success use videos at least 30 days old and
  rank within channel. Totals still favor older videos.
- **Shorts view counting changed.** Since March 31, 2025, YouTube counts a Shorts view on every
  play or replay, which inflates recent Shorts' views compared with long-form.
- **Hand tags.** Channel types are hand-assigned, and some types have only 1–3 channels (sports,
  gaming, how_to, faith, film), so treat their rows as anecdotes.
- **Shorts labels** come from undocumented playlists. They covered every video in this pull; if
  YouTube removes them, the model falls back to the date-aware duration rule.

## Documentation

| Doc | What's in it |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Components, data flow, and why each design choice was made |
| [docs/backfill.md](docs/backfill.md) | How the resumable backfill works, its failure modes, and how resume was tested |
| [docs/data-sources.md](docs/data-sources.md) | How the 50 channels were chosen, API endpoints and quota costs, known API quirks |
| [docs/runbook.md](docs/runbook.md) | Commands for running, monitoring, and recovering the pipeline |
| [dbt docs site](https://tcmiyamoto.github.io/youtube-channel-analytics/) | Interactive lineage graph, every model and column described, all tests (built from synthetic sample data by CI) |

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
| 7 | Findings | ✅ 6 questions answered; Shorts labeled from YouTube's own playlists |

The project began as a daily music-video tracker (phases 1–4 of that version are in the git
history) and was re-scoped to platform-wide channel analytics. Its warehouse objects were
kept in `legacy_music_*` schemas rather than deleted.
