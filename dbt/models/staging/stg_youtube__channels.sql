-- One row per channel per snapshot date, parsed from the raw channels.list payload.

with source as (

    select * from {{ source('youtube', 'raw_channels') }}

)

select
    channel_id,
    snapshot_date,
    extracted_at,
    payload -> 'snippet' ->> 'title'                                  as channel_title,
    payload -> 'snippet' ->> 'customUrl'                              as handle,
    (payload -> 'snippet' ->> 'publishedAt')::timestamptz             as channel_created_at,
    payload -> 'snippet' ->> 'country'                                as api_country,
    -- Subscriber counts are rounded by the API to 3 significant figures.
    (payload -> 'statistics' ->> 'subscriberCount')::bigint           as subscriber_count,
    (payload -> 'statistics' ->> 'viewCount')::bigint                 as view_count,
    (payload -> 'statistics' ->> 'videoCount')::integer               as video_count,
    (payload -> 'statistics' ->> 'hiddenSubscriberCount')::boolean    as is_subscriber_count_hidden,
    payload -> 'contentDetails' -> 'relatedPlaylists' ->> 'uploads'   as uploads_playlist_id,
    (payload -> 'status' ->> 'madeForKids')::boolean                  as is_made_for_kids,
    {{ topic_slugs('payload') }}                                      as topic_slugs
from source
