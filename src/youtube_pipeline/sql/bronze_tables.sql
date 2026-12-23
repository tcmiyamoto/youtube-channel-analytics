-- Bronze layer: raw API payloads, one snapshot per day.
-- Rows are never updated. Across days the tables only grow, which is what preserves
-- view-count history. The one exception: rerunning a date replaces that date's rows
-- (delete-then-insert in one transaction), so reruns never create duplicates.
-- The unique constraints are a second line of defence against duplicates.
-- Safe to run repeatedly (IF NOT EXISTS everywhere).

create schema if not exists bronze;

create table if not exists bronze.raw_channels (
    snapshot_date  date         not null,
    channel_id     text         not null,
    channel_handle text         not null,   -- the seed handle we looked up, for joining to artists.csv
    extracted_at   timestamptz  not null,
    run_id         text         not null,
    payload        jsonb        not null,
    constraint raw_channels_one_per_day unique (snapshot_date, channel_id)
);

create table if not exists bronze.raw_videos (
    snapshot_date  date         not null,
    video_id       text         not null,
    source         text         not null check (source in ('artist_uploads', 'music_chart')),
    extracted_at   timestamptz  not null,
    run_id         text         not null,
    payload        jsonb        not null,
    -- A video can arrive from both sources on the same day (an artist's video on the chart);
    -- staging dedupes those to one row per video per day.
    constraint raw_videos_one_per_day unique (snapshot_date, source, video_id)
);

-- The seed channel whose uploads playlist listed this video (null for chart videos).
-- Differs from payload.snippet.channelId for videos owned by a merged VEVO channel.
-- Added after the first snapshots, hence ALTER rather than part of CREATE TABLE.
alter table bronze.raw_videos add column if not exists seed_channel_id text;

create table if not exists bronze.raw_chart_entries (
    snapshot_date  date         not null,
    region_code    text         not null,
    rank           integer      not null check (rank > 0),
    video_id       text         not null,
    extracted_at   timestamptz  not null,
    run_id         text         not null,
    constraint raw_chart_entries_one_per_rank unique (snapshot_date, region_code, rank)
);

-- Audit log: one row per extract per run, never deleted. Answers "how much quota did
-- each run use?" and "did any seed handle stop resolving?"
create table if not exists bronze.extract_runs (
    run_id          text         not null,
    snapshot_date   date         not null,
    source          text         not null,
    started_at      timestamptz  not null,
    finished_at     timestamptz  not null,
    loaded_at       timestamptz  not null default now(),
    quota_units     integer      not null,
    channels        integer      not null,
    videos          integer      not null,
    chart_entries   integer      not null,
    missing_handles jsonb        not null default '[]'
);
