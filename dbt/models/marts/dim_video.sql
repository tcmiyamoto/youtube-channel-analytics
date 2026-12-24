-- One row per video: descriptive attributes. Measures live in fct_video.

with videos as (

    select * from {{ ref('stg_youtube__videos') }}

),

features as (

    select * from {{ ref('int_videos__features') }}

),

categories as (

    select * from {{ ref('seed_video_categories') }}

)

select
    videos.video_id,
    videos.channel_id,
    videos.owner_channel_id,
    videos.owner_channel_id <> videos.channel_id      as is_merged_channel_upload,
    videos.title,
    videos.description,
    videos.published_at,
    features.published_date,
    features.published_month,
    features.published_dow_utc,
    features.published_day_utc,
    features.published_hour_utc,

    videos.duration_seconds,
    features.duration_bucket,
    features.format,
    features.is_short,
    features.short_label_source,
    features.is_short_by_duration,
    videos.is_live_or_upcoming,
    videos.was_live_stream,
    videos.is_view_count_hidden,
    videos.has_shorts_thumbnail,

    videos.category_id,
    categories.category_name,
    videos.default_language,
    videos.default_audio_language,
    videos.definition,
    videos.has_captions,
    videos.is_licensed_content,
    videos.is_made_for_kids,
    videos.topic_slugs,
    videos.tags,
    features.tag_count,

    features.title_length,
    features.title_word_count,
    features.title_has_number,
    features.title_has_question,
    features.title_has_exclamation,
    features.title_has_hashtag,
    features.title_has_brackets,
    features.title_has_emoji,
    features.title_caps_ratio

from videos
inner join features using (video_id)
left join categories using (category_id)
