{#
    Q3: what do top-performing videos have in common?
    One row per mature video (old enough for views to settle; live/upcoming excluded).
    "Top" is judged within the video's own channel and format (Shorts vs long-form),
    so a mid MrBeast video isn't compared against a small channel's best.
    Compare is_top_decile videos with the rest on duration, title, tags, and timing.
#}

with videos as (

    select
        dim_video.*,
        fct_video.video_age_days,
        fct_video.view_count,
        fct_video.views_per_day,
        fct_video.likes_per_1k_views,
        fct_video.comments_per_1k_views
    from {{ ref('dim_video') }} as dim_video
    inner join {{ ref('fct_video') }} as fct_video using (video_id)
    where fct_video.is_mature
      and dim_video.format <> 'live_or_upcoming'
      and fct_video.view_count is not null  -- hidden stats (YouTube Originals)

),

ranked as (

    select
        *,
        round(percent_rank() over (partition by channel_id, is_short order by view_count)::numeric, 4)
            as view_percentile_in_channel
    from videos

)

select
    ranked.video_id,
    ranked.channel_id,
    channels.channel_name,
    channels.channel_type,
    ranked.title,
    ranked.format,
    ranked.is_short,
    ranked.view_count,
    ranked.views_per_day,
    ranked.view_percentile_in_channel,
    ranked.view_percentile_in_channel >= 0.9  as is_top_decile,
    ranked.likes_per_1k_views,
    ranked.comments_per_1k_views,
    ranked.video_age_days,

    ranked.duration_seconds,
    ranked.duration_bucket,
    ranked.published_dow_utc,
    ranked.published_day_utc,
    ranked.published_hour_utc,
    ranked.category_name,
    ranked.is_made_for_kids,
    ranked.has_captions,
    ranked.definition,
    ranked.tag_count,
    ranked.title_length,
    ranked.title_word_count,
    ranked.title_has_number,
    ranked.title_has_question,
    ranked.title_has_exclamation,
    ranked.title_has_hashtag,
    ranked.title_has_brackets,
    ranked.title_has_emoji,
    ranked.title_caps_ratio
from ranked
inner join {{ ref('dim_channel') }} as channels using (channel_id)
