-- Q3: which videos are growing fastest? Views gained over the trailing 7 days.
-- Grain: one row per video with at least one day-over-day delta in the window
-- (so this mart is empty until two daily snapshots exist).
with latest_date as (
    select max(snapshot_date) as snapshot_date from {{ ref('fct_video_daily_snapshot') }}
),

last_7_days as (
    select f.*
    from {{ ref('fct_video_daily_snapshot') }} as f
    cross join latest_date as ld
    where f.snapshot_date > ld.snapshot_date - 7
),

per_video as (
    select
        video_id,
        sum(views_delta)                                                   as views_gained_7d,
        sum(days_since_prev_snapshot) filter (where views_delta is not null) as days_covered,
        max(chart_region_count)                                            as max_chart_regions_7d,
        min(best_chart_rank)                                               as best_chart_rank_7d
    from last_7_days
    group by video_id
    having count(views_delta) > 0
),

latest_stats as (
    select distinct on (video_id) video_id, view_count, video_age_days
    from {{ ref('fct_video_daily_snapshot') }}
    order by video_id, snapshot_date desc
)

select
    p.video_id,
    d.title,
    d.channel_title,
    d.artist_name,
    d.primary_genre,
    d.api_genres,
    d.is_seed_artist,
    d.is_short,
    d.is_live_or_upcoming,
    d.published_at,
    l.video_age_days,
    l.view_count                                                            as latest_view_count,
    p.views_gained_7d,
    p.days_covered,
    round(p.views_gained_7d::numeric / nullif(p.days_covered, 0))           as avg_daily_views,
    round(p.views_gained_7d::numeric / nullif(l.view_count - p.views_gained_7d, 0), 4) as growth_rate_7d,
    p.max_chart_regions_7d,
    p.best_chart_rank_7d,
    rank() over (order by p.views_gained_7d desc)                           as velocity_rank
from per_video as p
inner join {{ ref('dim_video') }} as d on d.video_id = p.video_id
inner join latest_stats as l on l.video_id = p.video_id
