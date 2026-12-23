{#
    Q6: how does engagement differ by channel type, language, and country?
    One row per channel, carrying its type, language, and country for grouping.
    Rates are weighted (total likes / total views), and the totals behind them are kept,
    so rolling up to a type or country gives a correct weighted rate:
    sum(total_likes) / sum(views_with_likes_visible).
    Hidden like counts and disabled comments are excluded from the matching denominator.
#}

with videos as (

    select
        dim_video.channel_id,
        dim_video.is_made_for_kids,
        fct_video.view_count,
        fct_video.like_count,
        fct_video.comment_count,
        fct_video.likes_per_1k_views
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    where dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count > 0

),

per_channel as (

    select
        channel_id,
        count(*)                                                     as videos,
        sum(view_count)                                              as total_views,
        sum(like_count)                                              as total_likes,
        sum(view_count) filter (where like_count is not null)        as views_with_likes_visible,
        sum(comment_count)                                           as total_comments,
        sum(view_count) filter (where comment_count is not null)     as views_with_comments_open,
        round(count(*) filter (where comment_count is null)::numeric / count(*), 3)
                                                                     as share_comments_off,
        round(count(*) filter (where is_made_for_kids)::numeric / count(*), 3)
                                                                     as share_made_for_kids,
        round(percentile_cont(0.5) within group (order by likes_per_1k_views)::numeric, 2)
                                                                     as median_video_likes_per_1k_views
    from videos
    group by channel_id

)

select
    per_channel.channel_id,
    channels.channel_name,
    channels.channel_type,
    channels.primary_language,
    channels.country,
    per_channel.videos,
    per_channel.total_views,
    per_channel.total_likes,
    per_channel.views_with_likes_visible,
    per_channel.total_comments,
    per_channel.views_with_comments_open,
    round(1000.0 * per_channel.total_likes / nullif(per_channel.views_with_likes_visible, 0), 2)
                                                                     as likes_per_1k_views,
    round(1000.0 * per_channel.total_comments / nullif(per_channel.views_with_comments_open, 0), 2)
                                                                     as comments_per_1k_views,
    per_channel.median_video_likes_per_1k_views,
    per_channel.share_comments_off,
    per_channel.share_made_for_kids
from per_channel
inner join {{ ref('dim_channel') }} as channels using (channel_id)
