-- Q2: which genres dominate views, likes, and the Music chart?
-- Grain: one row per hand-tagged genre. Two genre lenses:
--   * seed genre: hand tags, covers only the 32 seed artists
--   * API topic genre: YouTube's topic tags, covers every chart video (any artist)
-- Plus how often the API topics agree with the hand tags.
with genre_labels as (
    -- k-pop's API counterpart is the broader "asian music" topic.
    select distinct seed_genre as genre, api_genre
    from {{ ref('topic_genre_map') }}
),

latest_date as (
    select max(snapshot_date) as snapshot_date from {{ ref('fct_video_daily_snapshot') }}
),

artist_rollup as (
    select
        primary_genre                 as genre,
        count(*)                      as artists,
        sum(videos)                   as videos,
        sum(total_views)              as total_views,
        sum(total_likes)              as total_likes,
        sum(views_gained_7d)          as views_gained_7d,
        sum(views_gained_30d)         as views_gained_30d,
        sum(chart_appearances)        as chart_appearances_seed_artists
    from {{ ref('mart_artist_popularity') }}
    group by primary_genre
),

long_form_latest as (
    select d.primary_genre as genre, d.api_genres, f.view_count
    from {{ ref('dim_video') }} as d
    inner join {{ ref('fct_video_daily_snapshot') }} as f on f.video_id = d.video_id
    inner join latest_date as ld on f.snapshot_date = ld.snapshot_date
    where d.is_seed_artist and not d.is_short and not d.is_live_or_upcoming
),

video_rollup as (
    select
        l.genre,
        round((percentile_cont(0.5) within group (order by l.view_count))::numeric) as median_views_per_long_form_video,
        avg((g.api_genre = any(l.api_genres))::integer)                             as video_topic_agreement
    from long_form_latest as l
    inner join genre_labels as g on g.genre = l.genre
    group by l.genre
),

seed_chart_days as (
    select primary_genre as genre, count(distinct snapshot_date) as chart_days_seed_artists
    from {{ ref('fct_chart_appearance') }}
    where is_seed_artist
    group by primary_genre
),

api_chart as (
    select api_genre, count(*) as chart_appearances_api_topic
    from {{ ref('fct_chart_appearance') }}, unnest(api_genres) as api_genre
    group by api_genre
),

total_chart as (
    select count(*) as all_chart_appearances from {{ ref('fct_chart_appearance') }}
),

artist_agreement as (
    select primary_genre as genre, avg(api_topic_agrees::integer) as artist_topic_agreement
    from {{ ref('dim_artist') }}
    group by primary_genre
)

select
    g.genre,
    g.api_genre                                                          as api_topic_genre,
    a.artists,
    a.videos,
    a.total_views,
    a.total_likes,
    v.median_views_per_long_form_video,
    a.views_gained_7d,
    a.views_gained_30d,
    coalesce(s.chart_days_seed_artists, 0)                               as chart_days_seed_artists,
    coalesce(a.chart_appearances_seed_artists, 0)                        as chart_appearances_seed_artists,
    coalesce(c.chart_appearances_api_topic, 0)                           as chart_appearances_api_topic,
    round(coalesce(c.chart_appearances_api_topic, 0)::numeric
          / nullif(t.all_chart_appearances, 0), 3)                       as share_of_chart_appearances_api_topic,
    round(aa.artist_topic_agreement, 3)                                  as artist_topic_agreement,
    round(v.video_topic_agreement, 3)                                    as video_topic_agreement
from genre_labels as g
left join artist_rollup as a on a.genre = g.genre
left join video_rollup as v on v.genre = g.genre
left join seed_chart_days as s on s.genre = g.genre
left join api_chart as c on c.api_genre = g.api_genre
left join artist_agreement as aa on aa.genre = g.genre
cross join total_chart as t
