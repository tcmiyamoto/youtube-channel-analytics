-- Q1. Which kinds of channels dominate subscribers vs views?
-- Channel totals come from the API (full catalog), so they aren't affected by the
-- 20k uploads-playlist cap. Rates are ratios of sums, so big channels weigh more.

select
    channel_type,
    count(*)                                                                    as channels,
    round(sum(subscriber_count) / 1e6)                                          as subscribers_m,
    round(100.0 * sum(subscriber_count) / sum(sum(subscriber_count)) over (), 1) as pct_of_subscribers,
    round(sum(channel_view_count) / 1e9)                                        as views_b,
    round(100.0 * sum(channel_view_count) / sum(sum(channel_view_count)) over (), 1) as pct_of_views,
    sum(channel_video_count)                                                    as videos,
    round(sum(channel_view_count) / sum(channel_video_count) / 1e6, 1)          as views_per_video_m,
    round(sum(channel_view_count)::numeric / sum(subscriber_count))             as views_per_subscriber
from {{ ref('mart_channel_overview') }}
group by channel_type
order by views_per_subscriber desc
