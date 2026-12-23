-- Seed artists enriched with their channel's latest snapshot. Grain: one row per artist channel.
with artists as (
    select * from {{ ref('artists') }}
),

latest_channel as (
    select distinct on (lower(channel_handle)) *
    from {{ ref('stg_youtube__channels') }}
    order by lower(channel_handle), snapshot_date desc, extracted_at desc
)

select
    c.channel_id,
    a.artist_name,
    a.channel_handle,
    a.primary_genre,
    c.channel_title,
    c.country_code,
    c.channel_published_at,
    c.subscriber_count,
    c.channel_view_count,
    c.public_video_count,
    c.topic_slugs,
    {{ api_genres('c.topic_slugs') }}                                    as api_genres,
    a.primary_genre = any({{ api_seed_genres('c.topic_slugs') }})        as api_topic_agrees,
    c.snapshot_date                                                      as last_snapshot_date
from artists as a
inner join latest_channel as c
    on lower(c.channel_handle) = lower(a.channel_handle)
