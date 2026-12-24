-- One row per seed channel: hand-tagged attributes, latest API stats, and backfill coverage.

with seed as (

    select * from {{ ref('seed_channels') }}

),

latest_stats as (

    select distinct on (channel_id) *
    from {{ ref('stg_youtube__channels') }}
    order by channel_id, snapshot_date desc

),

progress as (

    select distinct on (channel_id) *
    from {{ ref('stg_youtube__backfill_progress') }}
    order by channel_id, backfill_id desc

),

stored as (

    select channel_id, count(*) as videos_stored
    from {{ ref('stg_youtube__videos') }}
    group by channel_id

)

select
    seed.channel_id,
    seed.rank                                   as subscriber_rank,
    seed.channel_name,
    seed.channel_type,
    seed.primary_language,
    seed.country,
    latest_stats.handle,
    latest_stats.channel_created_at,
    latest_stats.uploads_playlist_id,
    latest_stats.is_made_for_kids,
    latest_stats.topic_slugs,

    latest_stats.snapshot_date                  as stats_as_of,
    latest_stats.subscriber_count,
    latest_stats.view_count                     as channel_view_count,
    latest_stats.video_count                    as channel_video_count,

    progress.backfill_status,
    progress.hit_playlist_cap,
    coalesce(stored.videos_stored, 0)           as videos_stored,
    -- Can slightly exceed 1: videos published between the channel snapshot and the pull.
    round(coalesce(stored.videos_stored, 0)::numeric / nullif(latest_stats.video_count, 0), 3) as video_coverage

from seed
left join latest_stats using (channel_id)
left join progress using (channel_id)
left join stored using (channel_id)
