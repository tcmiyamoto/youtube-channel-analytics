-- Q3. What do top-performing videos have in common?
-- "Top" = top 10% of views within the video's own channel and format (Shorts vs long-form),
-- among videos at least mature_video_min_days old. Ranking within channel removes the
-- effect of channel size; ranking within format removes the Shorts/long-form gap.

select
    case when is_short then 'short' else 'long_form' end                         as format_group,
    case when is_top_decile then 'top 10%' else 'rest' end                         as group_name,
    count(*)                                                                       as videos,
    round((percentile_cont(0.5) within group (order by duration_seconds))::numeric) as median_duration_s,
    round(avg(title_length))                                                       as avg_title_chars,
    round(100.0 * avg(title_has_number::int), 1)                                   as pct_title_number,
    round(100.0 * avg(title_has_question::int), 1)                                 as pct_title_question,
    round(100.0 * avg(title_has_exclamation::int), 1)                              as pct_title_exclamation,
    round(100.0 * avg(title_has_emoji::int), 1)                                    as pct_title_emoji,
    round(100.0 * avg(title_has_hashtag::int), 1)                                  as pct_title_hashtag,
    round(100.0 * avg(title_has_brackets::int), 1)                                 as pct_title_brackets,
    round(avg(title_caps_ratio), 2)                                                as avg_caps_ratio,
    round(avg(tag_count), 1)                                                       as avg_tags,
    round(100.0 * avg((published_dow_utc in (6, 7))::int), 1)                      as pct_weekend_upload,
    mode() within group (order by published_hour_utc)                              as most_common_hour_utc
from {{ ref('mart_video_success_factors') }}
group by 1, 2
order by 1, 2 desc
