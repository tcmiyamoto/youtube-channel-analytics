{#
    Q5: how do lifetime views relate to video age?
    One row per channel type x Shorts/long-form x age bucket. Reading across buckets
    shows how views accumulate (a cross-section of videos of different ages, not one
    video tracked over time).
#}

with videos as (

    select
        channels.channel_type,
        case when dim_video.is_short then 'short' else 'long_form' end as format_group,
        fct_video.video_age_days,
        fct_video.view_count,
        fct_video.views_per_day
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    inner join {{ ref('dim_channel') }} as channels on channels.channel_id = dim_video.channel_id
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null  -- hidden stats (YouTube Originals)

),

bucketed as (

    select
        *,
        case
            when video_age_days < 7    then 1
            when video_age_days < 30   then 2
            when video_age_days < 90   then 3
            when video_age_days < 365  then 4
            when video_age_days < 730  then 5
            when video_age_days < 1825 then 6
            else 7
        end as age_bucket_order
    from videos

)

select
    channel_type,
    format_group,
    age_bucket_order,
    (array['0-7 days', '7-30 days', '1-3 months', '3-12 months', '1-2 years', '2-5 years', '5+ years'])[age_bucket_order]
                                                                     as age_bucket,
    count(*)                                                         as videos,
    percentile_cont(0.5) within group (order by view_count)::bigint  as median_views,
    round(percentile_cont(0.5) within group (order by views_per_day)::numeric, 1)
                                                                     as median_views_per_day
from bucketed
group by channel_type, format_group, age_bucket_order
