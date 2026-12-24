-- Q2. Shorts vs long-form: share of each channel type's uploads and views.
-- is_short is YouTube's own label (Shorts playlists) where available; see
-- q2b_shorts_label_check for how much that matters.

with videos as (

    select dim_channel.channel_type, dim_video.format, dim_video.is_short, fct_video.view_count
    from {{ ref('fct_video') }} as fct_video
    join {{ ref('dim_video') }} as dim_video on dim_video.video_id = fct_video.video_id
    join {{ ref('dim_channel') }} as dim_channel on dim_channel.channel_id = dim_video.channel_id
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null

)

select
    coalesce(channel_type, 'ALL CHANNELS')                                         as channel_type,
    count(*)                                                                       as videos,
    round(100.0 * avg(is_short::int), 1)                                           as pct_uploads_shorts,
    round(100.0 * sum(view_count) filter (where is_short) / sum(view_count), 1)    as pct_views_from_shorts,
    round(100.0 * avg((format = 'short_61_180s')::int), 1)                         as pct_uploads_shorts_over_60s,
    round((percentile_cont(0.5) within group (order by view_count) filter (where is_short) / 1e3)::numeric)
                                                                                   as median_short_views_k,
    round((percentile_cont(0.5) within group (order by view_count) filter (where not is_short) / 1e3)::numeric)
                                                                                   as median_long_views_k
from videos
group by rollup (channel_type)
order by pct_views_from_shorts desc
