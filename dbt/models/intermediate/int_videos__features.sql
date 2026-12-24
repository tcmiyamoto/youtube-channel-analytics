{#
    Derived attributes for every video: format, duration bucket, upload timing,
    age, and title features. Business rules live here once, so every mart agrees.
#}

with videos as (

    select * from {{ ref('stg_youtube__videos') }}

),

listed_shorts as (

    select video_id from {{ ref('stg_youtube__shorts_playlist_items') }}

),

-- Can a channel's Shorts list be trusted for a given video? Yes if the list was paged
-- to the end, and read after the video was stored (a video added by today's incremental
-- run before its Shorts list was rechecked isn't covered yet). If the list hit the ~20k
-- playlist cap, only for videos at least as new as the oldest Short it lists.
shorts_lists as (

    select
        progress.channel_id,
        progress.is_shorts_list_done,
        progress.hit_shorts_playlist_cap,
        progress.shorts_list_checked_at,
        min(videos.published_at) as oldest_listed_short_at
    from {{ ref('stg_youtube__shorts_progress') }} as progress
    left join {{ ref('stg_youtube__shorts_playlist_items') }} as items
        on items.channel_id = progress.channel_id
    left join videos
        on videos.video_id = items.video_id
    group by 1, 2, 3, 4

),

labelled as (

    select
        videos.*,
        listed_shorts.video_id is not null as is_listed_short,
        coalesce(
            shorts_lists.is_shorts_list_done
            and videos.extracted_at <= shorts_lists.shorts_list_checked_at
            and (not shorts_lists.hit_shorts_playlist_cap
                 or videos.published_at >= shorts_lists.oldest_listed_short_at),
            false
        ) as is_covered_by_shorts_list,
        -- Fallback: Shorts launched (up to 60s) on shorts_launch_date and allowed up to
        -- shorts_max_seconds from shorts_max_seconds_since. Earlier short videos weren't Shorts.
        (videos.duration_seconds <= 60
            and videos.published_at >= '{{ var("shorts_launch_date") }}'::date)
        or (videos.duration_seconds <= {{ var('shorts_max_seconds') }}
            and videos.published_at >= '{{ var("shorts_max_seconds_since") }}'::date)
            as is_short_by_duration
    from videos
    left join listed_shorts on listed_shorts.video_id = videos.video_id
    left join shorts_lists on shorts_lists.channel_id = videos.channel_id

),

classified as (

    select
        *,
        case
            when is_live_or_upcoming       then false
            when is_covered_by_shorts_list then is_listed_short
            else coalesce(is_short_by_duration, false)
        end as is_short,
        case
            when is_live_or_upcoming       then null
            when is_covered_by_shorts_list then 'shorts_playlist'
            else 'duration_rule'
        end as short_label_source
    from labelled

)

select
    video_id,

    -- Format. Live/upcoming first: their zero durations would otherwise look like Shorts.
    case
        when is_live_or_upcoming                 then 'live_or_upcoming'
        when is_short and duration_seconds <= 60 then 'short_60s'
        when is_short                            then 'short_61_180s'
        else 'long_form'
    end                                                          as format,
    is_short,
    short_label_source,
    not is_live_or_upcoming and is_short_by_duration             as is_short_by_duration,

    case
        when is_live_or_upcoming      then null
        when duration_seconds <= 60   then '0-1 min'
        when duration_seconds <= 180  then '1-3 min'
        when duration_seconds <= 600  then '3-10 min'
        when duration_seconds <= 1200 then '10-20 min'
        when duration_seconds <= 3600 then '20-60 min'
        else '60+ min'
    end                                                          as duration_bucket,

    -- Upload timing in UTC: these channels publish worldwide, so no single local zone fits.
    published_at::date                                           as published_date,
    date_trunc('month', published_at)::date                      as published_month,
    extract(isodow from published_at at time zone 'UTC')::int    as published_dow_utc,   -- 1 = Monday
    trim(to_char(published_at at time zone 'UTC', 'Day'))        as published_day_utc,
    extract(hour from published_at at time zone 'UTC')::int      as published_hour_utc,

    -- Age when we read the stats: lifetime views depend heavily on it.
    round((extract(epoch from extracted_at - published_at) / 86400)::numeric, 1) as video_age_days,

    -- Title features
    char_length(title)                                           as title_length,
    cardinality(regexp_split_to_array(trim(title), '\s+'))       as title_word_count,
    title ~ '\d'                                                 as title_has_number,
    title ~ '\?'                                                 as title_has_question,
    title ~ '!'                                                  as title_has_exclamation,
    title ~ '#'                                                  as title_has_hashtag,
    title ~ '[\(\[\|]'                                           as title_has_brackets,
    title ~ '[\U0001F300-\U0001FAFF\u2600-\u27BF]'               as title_has_emoji,
    -- Share of Latin letters in capitals. Null for titles with no Latin letters
    -- (Hindi, Korean, Japanese...), where capitalisation doesn't exist.
    round(
        char_length(regexp_replace(title, '[^A-Z]', '', 'g'))::numeric
        / nullif(char_length(regexp_replace(title, '[^A-Za-z]', '', 'g')), 0),
        3
    )                                                            as title_caps_ratio,
    cardinality(tags)                                            as tag_count

from classified
