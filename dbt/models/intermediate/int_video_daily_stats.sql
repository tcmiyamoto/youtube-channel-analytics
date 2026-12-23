-- One row per video per snapshot date with day-over-day deltas.
-- Chart-only videos are only captured on days they chart, so gaps between snapshots are
-- possible: views_per_day divides the delta by the actual number of days between snapshots.
with videos as (
    select
        snapshot_date,
        video_id,
        channel_id,
        published_at,
        view_count,
        like_count,
        comment_count
    from {{ ref('stg_youtube__videos') }}
),

with_previous as (
    select
        *,
        lag(snapshot_date) over by_video  as prev_snapshot_date,
        lag(view_count) over by_video     as prev_view_count,
        lag(like_count) over by_video     as prev_like_count,
        lag(comment_count) over by_video  as prev_comment_count
    from videos
    window by_video as (partition by video_id order by snapshot_date)
)

select
    snapshot_date,
    video_id,
    channel_id,
    view_count,
    like_count,
    comment_count,
    prev_snapshot_date,
    snapshot_date - prev_snapshot_date                                as days_since_prev_snapshot,
    view_count - prev_view_count                                      as views_delta,
    like_count - prev_like_count                                      as likes_delta,
    comment_count - prev_comment_count                                as comments_delta,
    round(
        (view_count - prev_view_count)::numeric / nullif(snapshot_date - prev_snapshot_date, 0)
    )                                                                 as views_per_day,
    snapshot_date - (published_at at time zone 'UTC')::date           as video_age_days
from with_previous
