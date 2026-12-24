# Data sources

## Which channels, and why

**Source list:** Wikipedia, "List of most-subscribed YouTube channels", as of December 2026.

**Rule:** take the most-subscribed channels in order, skip **TV networks and news
channels**, and continue down the list until there are 50.

TV and news were excluded because their catalogs are mostly clipped broadcast episodes and
news segments. They behave like a TV schedule, not a YouTube channel, and would dominate
video counts. Excluded from the original top 50: SET India, Sony SAB, Zee TV, Colors TV,
WWE, HAR PAL GEO, Aaj Tak, ARY Digital HD.

The final list is in [dbt/seeds/seed_channels.csv](../dbt/seeds/seed_channels.csv).

### Hand-tagged columns

The API has no clean "type of channel" field, so three columns are tagged by hand:

| Column | Values | Notes |
|---|---|---|
| `channel_type` | creator, kids, music_label, music_artist, sports, how_to, film, faith, gaming | `film` covers studio and movie channels (Goldmines, YRF, Movieclips). Devotional music channels are `faith`. |
| `primary_language` | ISO 639 codes (en, hi, es, ko, pt, ru, ja, ml, bho) | The API's `defaultLanguage` is blank for most channels. Some short-form creators are close to non-verbal, so their tag is a best guess. |
| `country` | ISO 3166 codes | From the API's `snippet.country` where set; filled by hand for 4 channels that leave it blank. This is the country the channel declares, not necessarily its audience. |

Mix of the 50: 19 creators, 9 kids, 9 music labels, 5 music artists, 3 film, 2 faith,
1 sports, 1 how-to, 1 gaming. 14 are based in India.

## API endpoints

All calls cost 1 quota unit, whatever `part`s are requested, so each call asks for every
useful part. `search.list` (100 units) is never used.

| Endpoint | Used for | Per call | Parts |
|---|---|---|---|
| `channels.list?id=` | Channel stats and uploads playlist ID | 50 channels | snippet, statistics, contentDetails, topicDetails, brandingSettings, status |
| `playlistItems.list` | Video IDs in a channel's uploads playlist (newest first) | 50 IDs | contentDetails |
| `videos.list?id=` | Video details and stats | 50 videos | snippet, contentDetails, statistics, topicDetails, status, liveStreamingDetails |

Each channel's uploads playlist ID is its channel ID with `UC` replaced by `UU`; the code
reads it from `contentDetails.relatedPlaylists.uploads` instead of building it.

## Known API quirks

| Quirk | Effect | Handling |
|---|---|---|
| Uploads playlists stop at ~20,000 items | 5 channels can't be fully backfilled | Accepted; coverage reported per channel |
| Artist channels' playlists include merged VEVO uploads, whose `snippet.channelId` is the VEVO channel | Crediting by `channelId` drops those videos from the artist | Credit by `seed_channel_id` (the playlist's channel) |
| Live and upcoming streams report duration `P0D`, sometimes 0 views with likes | Skews duration and engagement stats | Flagged in staging and excluded from those stats |
| Shorts aren't labeled | No direct Shorts flag | Duration ≤ 180 s used as a proxy (Shorts can be 3 minutes since October 2024); 61–180 s broken out separately |
| Like counts can exceed view counts on a few videos | Real API anomalies, not a pipeline bug | dbt test warns above 0 rows, errors above 50 |
| Private and deleted videos are listed in playlists but return no details from `videos.list` | `videos_listed` > `videos_fetched` | Both counted in `backfill_progress` |
| Subscriber counts are rounded to 3 significant figures | Subscriber comparisons are approximate | Noted in findings |
| Stats are point-in-time | A video's views are as of when it was fetched (spread over the 2–3 day backfill) | `extracted_at` stored on every row |

## Shorts labels

The API has no field that says whether a video is a Short. Every channel has an undocumented
Shorts-only playlist, its uploads playlist ID with `UU` replaced by `UUSH`, which
`playlistItems.list` pages like any other playlist. After the uploads backfill, the pipeline pages
every channel's Shorts playlist (1,618 units for 79,574 Shorts) into
`bronze.raw_shorts_playlist_items`, with its own checkpoint table, `bronze.shorts_progress`.
A channel with no Shorts has no such playlist: the API returns `playlistNotFound` and the channel
is marked done with zero.

Why not a duration rule: the common "3 minutes or less" shortcut agreed with these labels for only
84% of videos, because 61–180 second videos only became Shorts in October 2024, and Shorts only
launched in September 2020. A date-aware rule agrees 96% and is the fallback in
`int_videos__features` if a channel's list is ever missing or capped. Each video's
`short_label_source` records which method labeled it.
