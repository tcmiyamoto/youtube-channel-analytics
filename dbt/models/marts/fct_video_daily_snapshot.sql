{{
    config(
        materialized='incremental',
        unique_key=['video_id', 'snapshot_date'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns'
    )
}}

-- Daily stats per video, incremental: each run only processes the last few days
-- (var incremental_lookback_days) and replaces those days, instead of rebuilding history.
-- Grain: one row per video per snapshot date.
with stats as (
    select *
    from {{ ref('int_video_daily_stats') }}
    {% if is_incremental() %}
    where snapshot_date >= (
        select coalesce(max(snapshot_date), date '1900-01-01') - {{ var('incremental_lookback_days') }}
        from {{ this }}
    )
    {% endif %}
),

chart_by_video_day as (
    select
        snapshot_date,
        video_id,
        count(*)                       as chart_region_count,
        min(chart_rank)                as best_chart_rank,
        bool_or(region_code = 'US')    as is_on_us_chart
    from {{ ref('stg_youtube__chart_entries') }}
    group by snapshot_date, video_id
)

select
    s.snapshot_date,
    s.video_id,
    s.channel_id,
    s.view_count,
    s.like_count,
    s.comment_count,
    s.views_delta,
    s.likes_delta,
    s.comments_delta,
    s.days_since_prev_snapshot,
    s.views_per_day,
    s.video_age_days,
    coalesce(c.chart_region_count, 0)  as chart_region_count,
    c.best_chart_rank,
    coalesce(c.is_on_us_chart, false)  as is_on_us_chart
from stats as s
left join chart_by_video_day as c
    on c.snapshot_date = s.snapshot_date
   and c.video_id = s.video_id
