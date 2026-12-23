{#
    Derived attributes for every video: format, duration bucket, upload timing,
    age, and title features. Business rules live here once, so every mart agrees.
#}

with videos as (

    select * from {{ ref('stg_youtube__videos') }}

)

select
    video_id,

    -- Format. Live/upcoming first: their zero durations would otherwise look like Shorts.
    case
        when is_live_or_upcoming                               then 'live_or_upcoming'
        when duration_seconds <= 60                            then 'short_60s'
        when duration_seconds <= {{ var('shorts_max_seconds') }} then 'short_61_180s'
        else 'long_form'
    end                                                          as format,
    not is_live_or_upcoming
        and duration_seconds <= {{ var('shorts_max_seconds') }}  as is_short,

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

from videos
