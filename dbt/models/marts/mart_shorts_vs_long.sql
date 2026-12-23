{#
    Q2: how much output and how many views come from Shorts vs long-form?
    One row per channel per format. Shares are within the channel.
    Totals are additive, so rolling up by channel_type gives correct shares.
#}

with videos as (

    select dim_video.channel_id, dim_video.format, fct_video.view_count, fct_video.like_count
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null  -- hidden stats (YouTube Originals)

),

by_format as (

    select
        channel_id,
        format,
        count(*)                                                        as videos,
        sum(view_count)                                                 as total_views,
        sum(like_count)                                                 as total_likes,
        percentile_cont(0.5) within group (order by view_count)::bigint as median_views
    from videos
    group by channel_id, format

)

select
    by_format.channel_id,
    channels.channel_name,
    channels.channel_type,
    by_format.format,
    by_format.videos,
    round(by_format.videos::numeric / sum(by_format.videos) over (partition by by_format.channel_id), 3)
                                                                        as share_of_channel_videos,
    by_format.total_views,
    round(by_format.total_views::numeric / nullif(sum(by_format.total_views) over (partition by by_format.channel_id), 0), 3)
                                                                        as share_of_channel_views,
    by_format.median_views,
    by_format.total_likes
from by_format
inner join {{ ref('dim_channel') }} as channels using (channel_id)
