{#
    Q4: does upload cadence relate to views per video?
    One row per channel per month with uploads. Median views use mature videos only, so
    recent months aren't penalised for videos that haven't finished accumulating views.
    For channels that hit the 20k playlist cap, months before the earliest stored video
    are missing and the earliest month is partial (is_partial_month).
#}

with videos as (

    select
        dim_video.channel_id,
        dim_video.published_month,
        dim_video.is_short,
        fct_video.view_count,
        fct_video.is_mature
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null  -- hidden stats (YouTube Originals)

),

monthly as (

    select
        channel_id,
        published_month,
        count(*)                                                    as uploads,
        count(*) filter (where is_short)                            as short_uploads,
        count(*) filter (where not is_short)                        as long_form_uploads,
        sum(view_count)                                             as total_views,
        count(*) filter (where is_mature)                           as mature_uploads,
        (percentile_cont(0.5) within group (order by view_count)
            filter (where is_mature))::bigint                       as median_views_mature
    from videos
    group by channel_id, published_month

)

select
    monthly.channel_id,
    channels.channel_name,
    channels.channel_type,
    monthly.published_month,
    monthly.uploads,
    monthly.short_uploads,
    monthly.long_form_uploads,
    monthly.total_views,
    monthly.mature_uploads,
    monthly.median_views_mature,
    channels.hit_playlist_cap
        and monthly.published_month = min(monthly.published_month) over (partition by monthly.channel_id)
                                                                    as is_partial_month
from monthly
inner join {{ ref('dim_channel') }} as channels using (channel_id)
