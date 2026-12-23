{#
    One row per video: performance as of when the backfill read it (extracted_at).
    Counts are lifetime totals at that moment, so compare videos of similar age or use
    views_per_day. Rates are per 1,000 views; null where the count is hidden or views are 0.
#}

with videos as (

    select * from {{ ref('stg_youtube__videos') }}

),

features as (

    select * from {{ ref('int_videos__features') }}

)

select
    videos.video_id,
    videos.channel_id,
    features.published_date,
    videos.extracted_at,
    features.video_age_days,
    features.video_age_days >= {{ var('mature_video_min_days') }} as is_mature,

    videos.view_count,
    videos.like_count,
    videos.comment_count,

    round(videos.view_count / greatest(features.video_age_days, 1), 1)          as views_per_day,
    round(1000.0 * videos.like_count / nullif(videos.view_count, 0), 2)          as likes_per_1k_views,
    round(1000.0 * videos.comment_count / nullif(videos.view_count, 0), 2)       as comments_per_1k_views

from videos
inner join features using (video_id)
