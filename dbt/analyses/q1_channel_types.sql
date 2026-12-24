-- Q1. Which kinds of channels dominate subscribers vs views?
-- The story is views per subscriber: how much viewing each subscriber brings. Channel
-- totals come from the API (full catalog), so they aren't affected by the 20k
-- uploads-playlist cap. Ratios are of sums, so big channels weigh more.

select
    coalesce(channel_type, 'ALL CHANNELS')                                       as channel_type,
    count(*)                                                                    as channels,
    round(sum(channel_view_count)::numeric / sum(subscriber_count))             as views_per_subscriber,
    round(100.0 * sum(subscriber_count) / max(total.subscribers), 1)            as pct_of_subscribers,
    round(100.0 * sum(channel_view_count) / max(total.views), 1)                as pct_of_views,
    round(sum(subscriber_count) / 1e6)                                          as subscribers_m,
    round(sum(channel_view_count) / 1e9)                                        as views_b
from {{ ref('mart_channel_overview') }}
cross join (
    select sum(subscriber_count) as subscribers, sum(channel_view_count) as views
    from {{ ref('mart_channel_overview') }}
) as total
group by rollup (channel_type)
order by channel_type is null, views_per_subscriber desc
