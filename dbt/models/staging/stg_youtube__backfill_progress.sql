-- Backfill state per channel. Pipeline metadata, used for coverage reporting.

select
    backfill_id,
    channel_id,
    status                      as backfill_status,
    pages_done,
    videos_listed,
    videos_fetched,
    playlist_total,
    -- The uploads playlist stops at ~20,000 items: these channels can't be fully covered.
    coalesce(playlist_total >= 20000, false) as hit_playlist_cap,
    started_at,
    finished_at
from {{ source('youtube', 'backfill_progress') }}
