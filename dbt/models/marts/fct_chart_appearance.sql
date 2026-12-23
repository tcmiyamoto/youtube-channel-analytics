-- One row per chart position per region per day, with the video's genre two ways:
-- the hand-tagged seed genre (seed artists only) and the API topic genres (every video).
select
    e.snapshot_date,
    e.region_code,
    e.chart_rank,
    e.video_id,
    d.channel_id,
    d.channel_title,
    d.is_seed_artist,
    d.artist_channel_id,
    d.artist_name,
    d.primary_genre,
    d.api_genres,
    v.view_count  as views_on_snapshot_date
from {{ ref('stg_youtube__chart_entries') }} as e
inner join {{ ref('dim_video') }} as d
    on d.video_id = e.video_id
left join {{ ref('stg_youtube__videos') }} as v
    on v.video_id = e.video_id
   and v.snapshot_date = e.snapshot_date
