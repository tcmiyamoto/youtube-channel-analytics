-- Shorts-playlist state per channel (latest backfill only).

select distinct on (channel_id)
    channel_id,
    backfill_id,
    status = 'done'                              as is_shorts_list_done,
    items_listed                                 as shorts_listed,
    playlist_total                               as shorts_playlist_total,
    -- Like uploads playlists, Shorts playlists likely stop at ~20,000 items.
    coalesce(playlist_total >= 20000, false)     as hit_shorts_playlist_cap,
    -- When the list was last read. A video stored after this hasn't been checked yet.
    updated_at                                   as shorts_list_checked_at
from {{ source('youtube', 'shorts_progress') }}
order by channel_id, backfill_id desc
