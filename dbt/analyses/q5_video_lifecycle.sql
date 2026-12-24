-- Q5. How do lifetime views relate to video age?
-- Cross-sectional: different videos at different ages, not the same videos tracked over
-- time. Older buckets also skew to channels' early years, and capped channels' oldest
-- videos are missing (20k playlist limit).

with videos as (

    select
        case when dim_video.is_short then 'short' else 'long_form' end as format_group,
        fct_video.video_age_days,
        fct_video.view_count,
        fct_video.views_per_day
    from {{ ref('fct_video') }} as fct_video
    join {{ ref('dim_video') }} as dim_video on dim_video.video_id = fct_video.video_id
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null

)

select
    format_group,
    case
        when video_age_days < 7    then '1: 0-7 days'
        when video_age_days < 30   then '2: 7-30 days'
        when video_age_days < 91   then '3: 1-3 months'
        when video_age_days < 365  then '4: 3-12 months'
        when video_age_days < 730  then '5: 1-2 years'
        when video_age_days < 1826 then '6: 2-5 years'
        else '7: 5+ years'
    end                                                                            as age_bucket,
    count(*)                                                                       as videos,
    round((percentile_cont(0.5) within group (order by view_count) / 1e3)::numeric) as median_views_k,
    round((percentile_cont(0.5) within group (order by views_per_day))::numeric)   as median_views_per_day
from videos
group by 1, 2
order by 1, 2
