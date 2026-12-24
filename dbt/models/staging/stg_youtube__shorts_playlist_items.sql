-- One row per video listed in its channel's Shorts playlist. If there is ever more than
-- one backfill, keep the newest listing.

select distinct on (video_id)
    video_id,
    seed_channel_id as channel_id,
    backfill_id,
    extracted_at
from {{ source('youtube', 'raw_shorts_playlist_items') }}
order by video_id, extracted_at desc
