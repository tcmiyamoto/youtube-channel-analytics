-- Q4. Do channels that post more get more views per video, or fewer?
-- Compared WITHIN each channel, so big and small channels aren't mixed: each channel's
-- months are split into quartiles by upload count, then median views per video
-- (videos at least mature_video_min_days old) are compared across quartiles, by format.
-- Months since 2019, complete months only, at least 3 mature uploads in the format.

with months as (

    select
        cadence.channel_id,
        cadence.published_month,
        cadence.uploads,
        dim_video.is_short,
        percentile_cont(0.5) within group (order by fct_video.view_count) as median_views
    from {{ ref('mart_upload_cadence') }} as cadence
    join {{ ref('dim_video') }} as dim_video
        on dim_video.channel_id = cadence.channel_id
       and dim_video.published_month = cadence.published_month
    join {{ ref('fct_video') }} as fct_video
        on fct_video.video_id = dim_video.video_id
    where not cadence.is_partial_month
      and cadence.published_month >= '2019-01-01'
      and fct_video.is_mature
      and dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null
    group by 1, 2, 3, 4
    having count(*) >= 3

),

ranked as (

    select *, ntile(4) over (partition by channel_id, is_short order by uploads) as cadence_quartile
    from months

)

select
    case when is_short then 'short' else 'long_form' end           as format_group,
    cadence_quartile,
    count(*)                                                       as channel_months,
    round(avg(uploads))                                            as avg_uploads_per_month,
    round((percentile_cont(0.5) within group (order by median_views) / 1e3)::numeric) as median_views_k
from ranked
group by 1, 2
order by 1, 2
