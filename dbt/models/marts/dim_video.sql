-- Latest attributes per video, plus first/last seen dates. Grain: one row per video.
-- Includes chart videos from channels outside the seed list (is_seed_artist = false).
-- Artist credit uses the seed channel whose uploads listed the video, because an artist's
-- uploads include videos owned by their VEVO channel (a different channel_id).
with latest as (
    select distinct on (video_id) *
    from {{ ref('stg_youtube__videos') }}
    order by video_id, snapshot_date desc, extracted_at desc
),

history as (
    select
        video_id,
        min(snapshot_date)       as first_seen_date,
        max(snapshot_date)       as last_seen_date,
        bool_or(in_music_chart)  as ever_on_chart,
        (array_agg(seed_channel_id order by snapshot_date desc)
            filter (where seed_channel_id is not null))[1] as seed_channel_id
    from {{ ref('stg_youtube__videos') }}
    group by video_id
)

select
    v.video_id,
    v.channel_id,
    v.channel_title,
    a.channel_id                                                     as artist_channel_id,
    (a.channel_id is not null and a.channel_id <> v.channel_id)      as is_merged_channel_upload,
    a.artist_name,
    a.primary_genre,
    (a.channel_id is not null)                                       as is_seed_artist,
    v.title,
    v.published_at,
    -- Upload timing in UTC: artists release worldwide, so no single local time zone fits.
    extract(isodow from v.published_at at time zone 'UTC')::integer  as published_iso_dow_utc,
    to_char(v.published_at at time zone 'UTC', 'Dy')                 as published_day_utc,
    extract(hour from v.published_at at time zone 'UTC')::integer    as published_hour_utc,
    v.duration_seconds,
    v.is_short,
    v.is_live_or_upcoming,
    v.category_id,
    v.definition,
    v.language_code,
    v.topic_slugs,
    {{ api_genres('v.topic_slugs') }}                                as api_genres,
    h.first_seen_date,
    h.last_seen_date,
    h.ever_on_chart
from latest as v
inner join history as h
    on h.video_id = v.video_id
left join {{ ref('dim_artist') }} as a
    -- Chart-only videos have no seed channel; fall back to the owner (a seed main channel).
    on a.channel_id = coalesce(h.seed_channel_id, v.channel_id)
