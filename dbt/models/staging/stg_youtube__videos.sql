-- One row per video per snapshot date. A video can arrive from both sources on the same
-- day (an artist's video on the chart); keep the latest payload and flag both sources.
with source as (
    select * from {{ source('youtube', 'raw_videos') }}
),

ranked as (
    select
        *,
        bool_or(source = 'artist_uploads') over same_video_day as in_artist_uploads,
        bool_or(source = 'music_chart') over same_video_day    as in_music_chart,
        -- Only artist_uploads rows carry it, and the chart row may be the one kept below.
        max(seed_channel_id) over same_video_day               as seed_channel_id_any,
        row_number() over (
            partition by video_id, snapshot_date
            order by extracted_at desc, source
        ) as row_num
    from source
    window same_video_day as (partition by video_id, snapshot_date)
),

parsed as (
    select
        snapshot_date,
        video_id,
        payload -> 'snippet' ->> 'channelId'                                   as channel_id,
        seed_channel_id_any                                                    as seed_channel_id,
        payload -> 'snippet' ->> 'channelTitle'                                as channel_title,
        payload -> 'snippet' ->> 'title'                                       as title,
        (payload -> 'snippet' ->> 'publishedAt')::timestamptz                  as published_at,
        payload -> 'snippet' ->> 'categoryId'                                  as category_id,
        payload -> 'snippet' ->> 'liveBroadcastContent'                        as live_broadcast_content,
        coalesce(
            payload -> 'snippet' ->> 'defaultAudioLanguage',
            payload -> 'snippet' ->> 'defaultLanguage'
        )                                                                      as language_code,
        payload -> 'contentDetails' ->> 'duration'                             as duration_iso,
        {{ iso8601_duration_to_seconds("payload -> 'contentDetails' ->> 'duration'") }} as duration_seconds,
        payload -> 'contentDetails' ->> 'definition'                           as definition,
        (payload -> 'contentDetails' ->> 'licensedContent')::boolean           as is_licensed_content,
        (payload -> 'statistics' ->> 'viewCount')::bigint                      as view_count,
        (payload -> 'statistics' ->> 'likeCount')::bigint                      as like_count,     -- null if hidden
        (payload -> 'statistics' ->> 'commentCount')::bigint                   as comment_count,  -- null if disabled
        {{ topic_slugs('payload') }}                                           as topic_slugs,
        in_artist_uploads,
        in_music_chart,
        extracted_at,
        run_id
    from ranked
    where row_num = 1
)

select
    *,
    -- Live and scheduled streams report a duration of P0D (0 seconds).
    (live_broadcast_content in ('live', 'upcoming') or duration_seconds = 0) as is_live_or_upcoming,
    (
        duration_seconds between 1 and {{ var('shorts_max_seconds') }}
        and live_broadcast_content = 'none'
    )                                                                        as is_short
from parsed
