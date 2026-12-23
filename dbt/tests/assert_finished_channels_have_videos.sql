-- Every seed channel must be registered for the backfill, and every channel the backfill
-- marked done must have videos stored. Returns the offending channels.
select channel_id, channel_name, backfill_status, videos_stored
from {{ ref('dim_channel') }}
where backfill_status is null
   or (backfill_status = 'done' and videos_stored = 0)
