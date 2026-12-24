{{
    config(
        materialized='incremental',
        unique_key=['video_id', 'snapshot_date'],
        incremental_strategy='delete+insert'
    )
}}
{#
    One row per video per daily reading, while the video is recent. Lets the lifecycle
    question be answered by following the same videos over time, not only by comparing
    different videos at different ages.
#}

with readings as (

    -- lag() runs over every reading, not just the reprocessed window: otherwise the first
    -- day in the window would lose its previous reading on each incremental run.
    select
        stats.*,
        stats.view_count - lag(stats.view_count) over (
            partition by stats.video_id order by stats.snapshot_date
        ) as views_since_previous_reading
    from {{ ref('stg_youtube__video_stats') }} as stats

)

select
    readings.video_id,
    readings.channel_id,
    readings.snapshot_date,
    readings.extracted_at,
    round((extract(epoch from readings.extracted_at - videos.published_at) / 86400)::numeric, 1) as video_age_days,
    readings.view_count,
    readings.like_count,
    readings.comment_count,
    readings.views_since_previous_reading
from readings
join {{ ref('stg_youtube__videos') }} as videos
    on videos.video_id = readings.video_id
{% if is_incremental() %}
-- Reprocess recent days so a same-day rerun or late reload is picked up.
where readings.snapshot_date >= (select max(snapshot_date) from {{ this }})
    - {{ var('incremental_lookback_days') }}
{% endif %}
