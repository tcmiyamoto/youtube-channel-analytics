{{ config(materialized='table') }}
{#
    One row per video, parsed from the raw videos.list payload.
    Materialized as a table rather than the usual staging view: parsing ~275k jsonb
    payloads is the expensive step, and every downstream model reads this one.
#}

with source as (

    select * from {{ source('youtube', 'raw_videos') }}

),

latest_reading as (

    -- A video is stored once per backfill. If there is ever more than one backfill,
    -- keep the newest reading of each video.
    select distinct on (video_id) *
    from source
    order by video_id, extracted_at desc

),

parsed as (

    select
        video_id,
        -- Credit the channel whose uploads playlist listed the video, not snippet.channelId:
        -- artist channels' playlists include merged VEVO uploads owned by another channel.
        seed_channel_id                                              as channel_id,
        payload -> 'snippet' ->> 'channelId'                         as owner_channel_id,
        backfill_id,
        extracted_at,

        (payload -> 'snippet' ->> 'publishedAt')::timestamptz        as published_at,
        payload -> 'snippet' ->> 'title'                             as title,
        payload -> 'snippet' ->> 'description'                       as description,
        array(
            select jsonb_array_elements_text(coalesce(payload -> 'snippet' -> 'tags', '[]'::jsonb))
        )                                                            as tags,
        (payload -> 'snippet' ->> 'categoryId')::integer             as category_id,
        payload -> 'snippet' ->> 'defaultLanguage'                   as default_language,
        payload -> 'snippet' ->> 'defaultAudioLanguage'              as default_audio_language,
        payload -> 'snippet' ->> 'liveBroadcastContent'              as live_broadcast_content,
        payload -> 'snippet' -> 'thumbnails' ? 'shortsAspectRatio'   as has_shorts_thumbnail,

        payload -> 'contentDetails' ->> 'duration'                   as duration_iso,
        {{ iso8601_duration_to_seconds("payload -> 'contentDetails' ->> 'duration'") }} as duration_seconds,
        payload -> 'contentDetails' ->> 'definition'                 as definition,
        (payload -> 'contentDetails' ->> 'caption')::boolean         as has_captions,
        (payload -> 'contentDetails' ->> 'licensedContent')::boolean as is_licensed_content,

        (payload -> 'status' ->> 'madeForKids')::boolean             as is_made_for_kids,
        payload -> 'status' ->> 'privacyStatus'                      as privacy_status,

        -- The API sends counts as strings. A missing like or comment count means the
        -- creator hid it or turned comments off, so it stays null rather than 0.
        (payload -> 'statistics' ->> 'viewCount')::bigint            as view_count,
        (payload -> 'statistics' ->> 'likeCount')::bigint            as like_count,
        (payload -> 'statistics' ->> 'commentCount')::bigint         as comment_count,

        -- YouTube Originals and some paid content hide their stats entirely.
        not coalesce((payload -> 'status' ->> 'publicStatsViewable')::boolean, true)
            or payload -> 'statistics' ->> 'viewCount' is null       as is_view_count_hidden,
        payload ? 'liveStreamingDetails'                             as was_live_stream,
        {{ topic_slugs('payload') }}                                 as topic_slugs

    from latest_reading

)

select
    *,
    -- Scheduled or in-progress streams report a zero duration and unreliable counts.
    live_broadcast_content in ('live', 'upcoming') or duration_seconds = 0 as is_live_or_upcoming
from parsed
