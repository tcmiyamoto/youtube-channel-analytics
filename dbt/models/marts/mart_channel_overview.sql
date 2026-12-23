{#
    Q1: which channels and channel types dominate subscribers vs views?
    One row per channel. Channel totals come from the channel itself (all-time,
    includes videos past the 20k playlist cap); per-video stats come from stored videos.
#}

with channels as (

    select * from {{ ref('dim_channel') }}

),

videos as (

    select dim_video.channel_id, dim_video.is_short, dim_video.published_date, fct_video.view_count
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null  -- hidden stats (YouTube Originals)

),

per_channel as (

    select
        channel_id,
        count(*)                                                        as videos_analyzed,
        sum(view_count)                                                 as stored_video_views,
        percentile_cont(0.5) within group (order by view_count)::bigint as median_views_per_video,
        round(count(*) filter (where is_short)::numeric / count(*), 3)  as shorts_share_of_uploads,
        round(sum(view_count) filter (where is_short)::numeric / nullif(sum(view_count), 0), 3)
                                                                        as shorts_share_of_views,
        min(published_date)                                             as first_stored_upload,
        max(published_date)                                             as latest_upload
    from videos
    group by channel_id

)

select
    channels.channel_id,
    channels.subscriber_rank,
    rank() over (order by channels.channel_view_count desc)            as view_rank,
    channels.channel_name,
    channels.channel_type,
    channels.primary_language,
    channels.country,
    channels.subscriber_count,
    channels.channel_view_count,
    channels.channel_video_count,
    round(channels.channel_view_count::numeric / nullif(channels.subscriber_count, 0), 1)
                                                                        as views_per_subscriber,
    round(channels.channel_view_count::numeric / nullif(channels.channel_video_count, 0))
                                                                        as avg_views_per_video,
    per_channel.median_views_per_video,
    per_channel.videos_analyzed,
    per_channel.shorts_share_of_uploads,
    per_channel.shorts_share_of_views,
    per_channel.first_stored_upload,
    per_channel.latest_upload,
    channels.video_coverage,
    channels.hit_playlist_cap,
    channels.stats_as_of
from channels
left join per_channel using (channel_id)
