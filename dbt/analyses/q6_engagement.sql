-- Q6. Likes and comments per view by channel type (language and country follow the same
-- pattern: swap channel_type for primary_language or country).
-- Weighted: total likes / views of videos with likes visible, so big videos count more.
-- Comments exclude videos with comments turned off.

select
    channel_type,
    count(*)                                                                        as channels,
    sum(videos)                                                                     as videos,
    round(1000.0 * sum(total_likes) / sum(views_with_likes_visible), 1)             as likes_per_1k_views,
    round(1000.0 * sum(total_comments) / nullif(sum(views_with_comments_open), 0), 2) as comments_per_1k_views,
    round(100.0 * sum(share_comments_off * videos) / sum(videos), 1)                as pct_videos_comments_off,
    round(100.0 * sum(share_made_for_kids * videos) / sum(videos), 1)               as pct_videos_made_for_kids
from {{ ref('mart_engagement') }}
group by channel_type
order by likes_per_1k_views desc
