# The resumable backfill

## The problem

| | |
|---|---|
| Videos to pull | ~275,000 (50 channels, capped at ~20,000 newest per channel by the API) |
| Quota cost | 2 units per 50 videos (one `playlistItems.list` + one `videos.list`) ≈ 11,000 units |
| Daily quota | 10,000 units, reset at midnight Pacific |

So the job can't finish in one run. It has to stop partway, possibly mid-channel, and
continue another day without losing or duplicating anything. A laptop going to sleep or a
process getting killed must be just as harmless.

## How it works

Code: [src/youtube_pipeline/backfill.py](../src/youtube_pipeline/backfill.py) and
[bronze.py](../src/youtube_pipeline/bronze.py).

1. **Snapshot the channels.** One `channels.list` call for all 50 IDs returns each
   channel's stats and its uploads playlist ID. Any channel not yet in
   `bronze.backfill_progress` gets a row with status `pending`.
2. **Work through unfinished channels in seed rank order.** For each one, start from its
   saved `next_page_token` (null = first page).
3. **Per page:** fetch 50 video IDs from the playlist, fetch their details, write them to
   `data/landing/backfill/.../page_NNNNN.jsonl`, then load.
4. **Load and checkpoint atomically.** In one database transaction:
   - insert the page's videos into `bronze.raw_videos` (`ON CONFLICT DO NOTHING`)
   - set the channel's `next_page_token` to the next page, bump its counters, and mark it
     `done` if there is no next page
5. **Stop cleanly** when the remaining budget can't cover another page, when every
   channel is done, or when YouTube reports the daily quota is gone. Write a row to
   `bronze.backfill_runs` with the stop reason.

### Why the checkpoint shares the data's transaction

If the checkpoint were saved separately from the data, there would be two orders, each
with a failure gap:

- **Data first, then checkpoint:** a crash in between re-fetches a page whose rows are
  already stored. That's survivable with dedup, but counters drift.
- **Checkpoint first, then data:** a crash in between **skips a page forever**.

With both in one transaction, Postgres guarantees they commit together or not at all. The
worst case is redoing the one page that was in flight, and `ON CONFLICT DO NOTHING` makes
that redo a no-op.

## Failure modes

| What happens | Result | Next run |
|---|---|---|
| Budget runs out | Stops before starting a page it can't finish. Exit code 0. | Resumes at the next page |
| YouTube daily quota exhausted | Stops, `stop_reason = youtube_daily_quota`. Exit code 0. | Resumes after midnight Pacific |
| Process killed / laptop sleeps mid-page | In-flight transaction rolls back. No audit row for a hard kill. | Redoes that one page |
| Transient API error (5xx, 429, rate limit) | Retried with exponential backoff (1, 2, 4, 8 s) | n/a |
| Retries eat the last of the budget mid-page | Page discarded, `stop_reason = budget` | Redoes that page |
| Non-retryable API error | Run stops, `stop_reason = error`, exit code 1 | Retries from the same page |
| Channel uploads new videos between runs | Playlist shifts; the resumed page repeats a few videos | Deduped, harmless |
| Channel deletes videos between runs | Playlist shifts the other way; a few videos could be missed | Accepted risk over a 2–3 day window |

Page tokens are positions in the playlist, not bookmarks to a specific video. That's why the
last two rows exist.

## How resume was tested (2026-12-22)

Run against the real API, on the real backfill:

| Step | Command | Result |
|---|---|---|
| 1. Partial run | `backfill --max-pages 3` | MrBeast pages 1–3, 150 videos, 7 units |
| 2. Resume | `backfill --max-pages 3` | Log: "resuming at page 4". 300 videos total. |
| 3. Hard crash | `backfill` then `kill -9` after 9 s | MrBeast finished (1,024 / 1,024). T-Series stopped after 9 committed pages. |
| 4. Resume after crash | `backfill --max-pages 5` | "resuming at page 10" (the page in flight when killed). |
| 5. Budget stop | `backfill --budget 6` | 2 pages, stopped at 5/6 units, `stop_reason = budget`, exit 0 |

Integrity checks after step 4:

- `count(*) = count(distinct video_id)` in `raw_videos`: 1,724 = 1,724 (no duplicates)
- Per channel, `videos_inserted` in the checkpoint = rows actually stored (checkpoint and data agree)
- MrBeast `videos_listed` = playlist total = 1,024 (no skipped pages)
- One landing file per committed page (21 and 14)

These become automated tests (mocked API) in Phase 6.

## Coverage

When a channel is `done`, `python -m youtube_pipeline status` compares stored videos with the
channel's own `videoCount`. Coverage below 100% has three known causes:

- the ~20,000 newest-videos cap (T-Series, T-Series Bhakti Sagar, ZAMZAM BROTHERS, Wave
  Music, Movieclips); the playlist reports `totalResults` of exactly 20,000 for these
- private, deleted, or members-only videos, which are listed but return no details
- `videoCount` itself counting things the playlist doesn't list
