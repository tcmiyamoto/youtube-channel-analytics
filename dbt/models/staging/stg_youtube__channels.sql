-- One row per channel per snapshot date, with the JSON payload parsed into typed columns.
with source as (
    select * from {{ source('youtube', 'raw_channels') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by channel_id, snapshot_date
            order by extracted_at desc
        ) as row_num
    from source
)

select
    snapshot_date,
    channel_id,
    channel_handle,
    payload -> 'snippet' ->> 'title'                                  as channel_title,
    payload -> 'snippet' ->> 'customUrl'                              as custom_url,
    (payload -> 'snippet' ->> 'publishedAt')::timestamptz             as channel_published_at,
    payload -> 'snippet' ->> 'country'                                as country_code,
    -- YouTube rounds subscriber counts to 3 significant figures; null when the owner hides it.
    case
        when (payload -> 'statistics' ->> 'hiddenSubscriberCount')::boolean then null
        else (payload -> 'statistics' ->> 'subscriberCount')::bigint
    end                                                               as subscriber_count,
    (payload -> 'statistics' ->> 'viewCount')::bigint                 as channel_view_count,
    (payload -> 'statistics' ->> 'videoCount')::integer               as public_video_count,
    payload -> 'contentDetails' -> 'relatedPlaylists' ->> 'uploads'   as uploads_playlist_id,
    {{ topic_slugs('payload') }}                                      as topic_slugs,
    extracted_at,
    run_id
from deduped
where row_num = 1
