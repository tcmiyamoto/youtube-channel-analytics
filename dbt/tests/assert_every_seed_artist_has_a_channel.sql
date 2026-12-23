-- Warns when a handle in seeds/artists.csv didn't resolve to a channel in the latest snapshot,
-- which would silently drop that artist from dim_artist and every mart.
{{ config(severity='warn') }}

select a.artist_name, a.channel_handle
from {{ ref('artists') }} as a
left join {{ ref('dim_artist') }} as d
    on lower(d.channel_handle) = lower(a.channel_handle)
where d.channel_id is null
