-- Daily statistics readings for recent videos, one per video per day.

select
    video_id,
    seed_channel_id                                          as channel_id,
    snapshot_date,
    extracted_at,
    -- Null stays null: hidden counts are not zero.
    (payload -> 'statistics' ->> 'viewCount')::bigint        as view_count,
    (payload -> 'statistics' ->> 'likeCount')::bigint        as like_count,
    (payload -> 'statistics' ->> 'commentCount')::bigint     as comment_count
from {{ source('youtube', 'raw_video_stats') }}
