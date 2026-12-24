# Architecture

## Data flow

```mermaid
sequenceDiagram
    participant R as Backfill run
    participant Y as YouTube API
    participant L as Landing (files)
    participant B as Bronze (Postgres)

    R->>Y: channels.list (50 IDs, 1 unit)
    R->>B: replace today's raw_channels snapshot
    R->>B: register new channels in backfill_progress
    loop each unfinished channel, each page, until budget runs out
        R->>B: read saved page token
        R->>Y: playlistItems.list (50 video IDs, 1 unit)
        R->>Y: videos.list (50 videos' details, 1 unit)
        R->>L: write page_NNNNN.jsonl
        R->>B: BEGIN; insert videos; advance checkpoint; COMMIT
    end
    R->>B: insert backfill_runs audit row
```

Then dbt builds silver and gold from bronze, and Soda checks bronze and gold (Phases 4–5).

## Components

| Component | Runs where | Role |
|---|---|---|
| `src/youtube_pipeline` | `.venv` locally, or inside the Airflow container | API client, backfill loop, bronze loads |
| `warehouse` Postgres 16 | Docker, host port 5433 | bronze, silver, gold schemas |
| `airflow-db` Postgres 16 | Docker, internal only | Airflow's own metadata |
| Airflow 3.4 (api-server, scheduler, dag-processor) | Docker, UI on port 8080 | scheduling and retries |
| dbt | `.venv` locally, or inside the Airflow container | silver and gold models and tests |

### Bronze tables

| Table | Grain | Notes |
|---|---|---|
| `bronze.raw_channels` | channel × snapshot date | Full `channels.list` payload. Rerunning a date replaces that date. |
| `bronze.raw_videos` | video × backfill | Full `videos.list` payload, plus `seed_channel_id` (which playlist it came from). |
| `bronze.backfill_progress` | channel × backfill | Resume position and counters. The only table updated in place. |
| `bronze.backfill_runs` | run | Quota used, pages, rows inserted, and why the run stopped. |
| `bronze.raw_shorts_playlist_items` | backfill, video | IDs listed in each channel's Shorts-only playlist: YouTube's own Shorts labels. |
| `bronze.shorts_progress` | backfill, channel | Checkpoint for paging the Shorts playlists. Updated in place. |
| `bronze.raw_video_stats` | video × day | Daily statistics for videos under 30 days old (the incremental refresh). A same-day rerun replaces that day's reading. |

DDL: [src/youtube_pipeline/sql/bronze_tables.sql](../src/youtube_pipeline/sql/bronze_tables.sql).

## Design decisions

**Medallion layers (bronze → silver → gold).** Bronze keeps the API's raw JSON exactly as
received, so any parsing mistake in dbt can be fixed and rebuilt without calling the API
again. Silver does typing and cleanup once; gold is shaped for the questions.

**Raw payloads in `jsonb`, not parsed columns.** The API returns about 50 fields per video
and the useful ones aren't all known up front. Storing the whole payload costs about 2.3 KB a
video after Postgres compression (~650 MB for the full backfill) and means a new question never requires a re-pull.

**A landing zone of files between the API and the database.** Each page is written to a
JSON-lines file before it's loaded. If a load fails, or the bronze schema changes, a page
can be reloaded from disk without spending quota. Files are written atomically (temp file
then rename), so a half-written file is never read.

**Bulk, idempotent loads.** Rows go in with multi-row `INSERT`s (`execute_values`), not one
statement per row. Unique keys plus `ON CONFLICT DO NOTHING` (videos) or
delete-then-insert by date (channel snapshots) mean rerunning anything never creates
duplicates.

**Checkpoint in the same transaction as the data.** See [backfill.md](backfill.md). This is
the core design choice of the extract.

**Credit videos by playlist, not by `snippet.channelId`.** Some artist channels' uploads
playlists include videos owned by a merged VEVO channel. Recording `seed_channel_id` keeps
those videos attributed to the channel that actually shows them.

**One-time backfill, then a daily top-up.** The questions are about catalogs, so the heavy
lifting is the one-time backfill. Once it's done, each daily run reads only the newest page
of every uploads and Shorts playlist, stopping at the first video already stored, and
re-reads stats for videos under 30 days old: about 200 quota units a day. The order matters:
new uploads first, then Shorts lists, so a video only takes a Shorts label from a list read
after it was stored (dbt checks this and otherwise falls back to the duration rule).

**Two Postgres containers.** Airflow's metadata and the warehouse are kept apart, as in
production: the warehouse can be wiped or rebuilt without touching Airflow's state.

**Airflow LocalExecutor, no Celery.** Tasks run as subprocesses of the scheduler, so there's
no Redis broker or worker containers. The whole stack uses about 1.3 GB of RAM, which fits
on a laptop.

**Extraction logic in `src/`, Airflow tasks as thin wrappers.** Everything can be run and
tested from the command line without Airflow (`python -m youtube_pipeline ...`).

**Secrets only in `.env`.** The API key is read from the environment, kept out of `repr()`
and error messages (request URLs contain it), and never committed. Airflow gets the
warehouse connection from an environment variable, not its UI.
