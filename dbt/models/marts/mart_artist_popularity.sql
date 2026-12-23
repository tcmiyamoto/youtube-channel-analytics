-- Q1: which artists have the most popular videos, all time and right now?
-- Grain: one row per seed artist. "All time" = view counts as of the latest snapshot;
-- "right now" = views gained over the trailing 7 and 30 days, plus chart presence.
-- Growth columns are null until at least two daily snapshots exist (see days_of_history).
with latest_date as (
    select max(snapshot_date) as snapshot_date from {{ ref('fct_video_daily_snapshot') }}
),

artist_videos as (
    -- Each seed-artist video as of the latest snapshot. Videos that were deleted or made
    -- private drop out because they no longer appear in the latest snapshot.
    select
        d.artist_channel_id as channel_id,
        d.video_id,
        d.title,
        d.is_short,
        d.is_live_or_upcoming,
        f.view_count,
        f.like_count
    from {{ ref('dim_video') }} as d
    inner join {{ ref('fct_video_daily_snapshot') }} as f
        on f.video_id = d.video_id
    inner join latest_date as ld
        on f.snapshot_date = ld.snapshot_date
    where d.is_seed_artist
),

video_rollup as (
    select
        channel_id,
        count(*)                                                        as videos,
        count(*) filter (where not is_short and not is_live_or_upcoming) as long_form_videos,
        count(*) filter (where is_short)                                as shorts,
        sum(view_count)                                                 as total_views,
        sum(like_count)                                                 as total_likes,
        percentile_cont(0.5) within group (order by view_count)         as median_views_per_video,
        percentile_cont(0.5) within group (order by view_count)
            filter (where not is_short and not is_live_or_upcoming)     as median_views_per_long_form_video
    from artist_videos
    group by channel_id
),

top_video as (
    select distinct on (channel_id)
        channel_id,
        video_id    as top_video_id,
        title       as top_video_title,
        view_count  as top_video_views
    from artist_videos
    order by channel_id, view_count desc nulls last
),

growth as (
    select
        d.artist_channel_id as channel_id,
        sum(f.views_delta) filter (where f.snapshot_date > ld.snapshot_date - 7)   as views_gained_7d,
        sum(f.views_delta) filter (where f.snapshot_date > ld.snapshot_date - 30)  as views_gained_30d,
        count(distinct f.snapshot_date)                                             as days_of_history
    from {{ ref('fct_video_daily_snapshot') }} as f
    inner join {{ ref('dim_video') }} as d
        on d.video_id = f.video_id
    cross join latest_date as ld
    where d.is_seed_artist
    group by d.artist_channel_id
),

chart as (
    select
        artist_channel_id as channel_id,
        count(distinct snapshot_date)                                      as chart_days,
        count(*)                                                           as chart_appearances,
        count(distinct region_code)                                        as chart_regions,
        count(distinct snapshot_date) filter (where region_code = 'US')    as us_chart_days,
        min(chart_rank)                                                    as best_chart_rank
    from {{ ref('fct_chart_appearance') }}
    where is_seed_artist
    group by artist_channel_id
)

select
    a.channel_id,
    a.artist_name,
    a.primary_genre,
    a.subscriber_count,
    r.videos,
    r.long_form_videos,
    r.shorts,
    r.total_views,
    r.total_likes,
    a.channel_view_count                                      as channel_reported_views,
    -- Tracked video views / YouTube's channel total. Below 1 is normal (deleted and private
    -- videos still count toward the channel total); far below 1 means videos are missing.
    round(r.total_views::numeric / nullif(a.channel_view_count, 0), 2) as view_coverage,
    round(r.median_views_per_video::numeric)                  as median_views_per_video,
    round(r.median_views_per_long_form_video::numeric)        as median_views_per_long_form_video,
    t.top_video_id,
    t.top_video_title,
    t.top_video_views,
    g.views_gained_7d,
    g.views_gained_30d,
    g.days_of_history,
    coalesce(c.chart_days, 0)                                 as chart_days,
    coalesce(c.chart_appearances, 0)                          as chart_appearances,
    coalesce(c.chart_regions, 0)                              as chart_regions,
    coalesce(c.us_chart_days, 0)                              as us_chart_days,
    c.best_chart_rank,
    rank() over (order by r.total_views desc nulls last)      as all_time_views_rank,
    rank() over (order by g.views_gained_7d desc nulls last)  as views_gained_7d_rank
from {{ ref('dim_artist') }} as a
left join video_rollup as r on r.channel_id = a.channel_id
left join top_video as t on t.channel_id = a.channel_id
left join growth as g on g.channel_id = a.channel_id
left join chart as c on c.channel_id = a.channel_id
