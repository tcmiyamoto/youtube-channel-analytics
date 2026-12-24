-- Bronze layer: raw API payloads, loaded by Python. Safe to run repeatedly.
--
-- raw_channels and raw_videos are append-only: rows are never updated, and the unique
-- constraints make reloads harmless. backfill_progress is the one table updated in
-- place, because it holds pipeline state (where to resume), not source data.

create schema if not exists bronze;

-- One snapshot of every seed channel per date: written at the start of each backfill
-- run and by the weekly refresh. Rerunning a date replaces that date's rows.
create table if not exists bronze.raw_channels (
    snapshot_date  date         not null,
    channel_id     text         not null,
    extracted_at   timestamptz  not null,
    run_id         text         not null,
    payload        jsonb        not null,
    constraint raw_channels_one_per_day unique (snapshot_date, channel_id)
);

-- Every video found in a seed channel's uploads playlist, once per backfill.
-- Stats inside the payload are as of extracted_at.
create table if not exists bronze.raw_videos (
    backfill_id     text         not null,
    video_id        text         not null,
    -- The seed channel whose uploads playlist listed this video. Can differ from
    -- payload.snippet.channelId (e.g. merged VEVO uploads on an artist channel).
    seed_channel_id text         not null,
    extracted_at    timestamptz  not null,
    run_id          text         not null,
    payload         jsonb        not null,
    constraint raw_videos_one_per_backfill unique (backfill_id, video_id)
);

-- Where each channel's backfill stands. Updated in the same transaction as the page of
-- videos it describes, so the checkpoint and the data can never disagree.
create table if not exists bronze.backfill_progress (
    backfill_id         text         not null,
    channel_id          text         not null,
    seed_rank           integer      not null,
    uploads_playlist_id text         not null,
    status              text         not null default 'pending'
                        check (status in ('pending', 'in_progress', 'done')),
    next_page_token     text,                     -- null = start from the first page
    pages_done          integer      not null default 0,
    videos_listed       integer      not null default 0,  -- IDs the playlist returned
    videos_fetched      integer      not null default 0,  -- of those, details returned (not private/deleted)
    videos_inserted     integer      not null default 0,  -- of those, new rows in raw_videos
    playlist_total      integer,                  -- playlist's own count (pageInfo.totalResults)
    started_at          timestamptz,
    finished_at         timestamptz,
    updated_at          timestamptz  not null default now(),
    primary key (backfill_id, channel_id)
);

-- Audit log: one row per backfill run. Answers "how much quota did each run use,
-- how far did it get, and why did it stop?"
create table if not exists bronze.backfill_runs (
    run_id          text         primary key,
    backfill_id     text         not null,
    started_at      timestamptz  not null,
    finished_at     timestamptz  not null,
    quota_cap       integer      not null,
    quota_units     integer      not null,
    pages           integer      not null,
    videos_inserted integer      not null,
    stop_reason     text         not null  -- complete | budget | max_pages | youtube_daily_quota | error
);

-- Shorts labels. The API has no "is this a Short" field, but every channel has an
-- undocumented Shorts-only playlist: its uploads playlist ID with UU swapped for UUSH.
-- A video listed there is a Short, by YouTube's own classification. IDs only: the
-- video details are already in raw_videos.
create table if not exists bronze.raw_shorts_playlist_items (
    backfill_id     text         not null,
    video_id        text         not null,
    seed_channel_id text         not null,
    extracted_at    timestamptz  not null,
    run_id          text         not null,
    constraint raw_shorts_one_per_backfill unique (backfill_id, video_id)
);

-- Checkpoint for paging each channel's Shorts playlist, same pattern as backfill_progress.
create table if not exists bronze.shorts_progress (
    backfill_id         text         not null,
    channel_id          text         not null,
    seed_rank           integer      not null,
    shorts_playlist_id  text         not null,
    status              text         not null default 'pending'
                        check (status in ('pending', 'in_progress', 'done')),
    next_page_token     text,
    pages_done          integer      not null default 0,
    items_listed        integer      not null default 0,
    playlist_total      integer,                  -- 0 when the channel has no Shorts playlist
    updated_at          timestamptz  not null default now(),
    primary key (backfill_id, channel_id)
);

-- Daily stats for recent videos (the incremental refresh). One reading per video per
-- day: a rerun the same day replaces that day's reading. Lets dbt track how new videos
-- gain views over their first weeks.
create table if not exists bronze.raw_video_stats (
    snapshot_date   date         not null,
    video_id        text         not null,
    seed_channel_id text         not null,
    extracted_at    timestamptz  not null,
    run_id          text         not null,
    payload         jsonb        not null,
    constraint raw_video_stats_one_per_day unique (snapshot_date, video_id)
);
