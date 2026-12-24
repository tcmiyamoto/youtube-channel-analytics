"""Shorts labels from each channel's Shorts-only playlist (resumable, like the main backfill).

The Data API has no field saying whether a video is a Short. Every channel does have an
undocumented Shorts-only playlist, its uploads playlist ID with UU replaced by UUSH, which
playlistItems.list pages through like any other playlist. Membership is YouTube's own
classification, so it beats any duration rule.

Runs after the uploads backfill is complete. Each page costs 1 unit (IDs only; the video
details are already in bronze.raw_videos). The page's IDs and the checkpoint are saved in
one transaction, exactly like bronze.save_page.

Caveat: the playlist is undocumented and could change. dbt falls back to a date-aware
duration rule for any channel whose Shorts list is missing or incomplete.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import execute_values

from youtube_pipeline import landing
from youtube_pipeline.youtube_client import (
    PlaylistNotFoundError,
    QuotaCapReachedError,
    QuotaExceededError,
    YouTubeClient,
)

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ShortsProgress:
    channel_id: str
    seed_rank: int
    shorts_playlist_id: str
    next_page_token: str | None
    pages_done: int


@dataclass
class ShortsResult:
    stop_reason: str  # complete | budget | max_pages | youtube_daily_quota
    pages: int = 0
    items_inserted: int = 0


def register_channels(conn: PgConnection, *, backfill_id: str) -> None:
    """Add a Shorts checkpoint row for every channel in the uploads backfill (existing rows kept)."""
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            insert into bronze.shorts_progress (backfill_id, channel_id, seed_rank, shorts_playlist_id)
            select backfill_id, channel_id, seed_rank, 'UUSH' || substr(uploads_playlist_id, 3)
            from bronze.backfill_progress
            where backfill_id = %s
            on conflict (backfill_id, channel_id) do nothing
            """,
            (backfill_id,),
        )


def unfinished_channels(conn: PgConnection, *, backfill_id: str) -> list[ShortsProgress]:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            select channel_id, seed_rank, shorts_playlist_id, next_page_token, pages_done
            from bronze.shorts_progress
            where backfill_id = %s and status <> 'done'
            order by seed_rank
            """,
            (backfill_id,),
        )
        return [ShortsProgress(*row) for row in cur.fetchall()]


def save_page(
    conn: PgConnection,
    *,
    backfill_id: str,
    channel_id: str,
    run_id: str,
    video_ids: list[str],
    extracted_at: str,
    next_page_token: str | None,
    playlist_total: int | None,
) -> int:
    """Insert one page of Shorts IDs and advance the checkpoint, atomically. Returns new IDs."""
    with conn, conn.cursor() as cur:
        inserted = []
        if video_ids:
            inserted = execute_values(
                cur,
                """
                insert into bronze.raw_shorts_playlist_items
                    (backfill_id, video_id, seed_channel_id, extracted_at, run_id)
                values %s
                on conflict (backfill_id, video_id) do nothing
                returning video_id
                """,
                [(backfill_id, vid, channel_id, extracted_at, run_id) for vid in video_ids],
                fetch=True,
            )
        cur.execute(
            """
            update bronze.shorts_progress
            set next_page_token = %(token)s,
                status          = case when %(token)s is null then 'done' else 'in_progress' end,
                pages_done      = pages_done + 1,
                items_listed    = items_listed + %(listed)s,
                playlist_total  = coalesce(%(total)s, playlist_total),
                updated_at      = now()
            where backfill_id = %(backfill_id)s and channel_id = %(channel_id)s
            """,
            {"token": next_page_token, "listed": len(video_ids), "total": playlist_total,
             "backfill_id": backfill_id, "channel_id": channel_id},
        )
    return len(inserted)


def mark_no_shorts_playlist(conn: PgConnection, *, backfill_id: str, channel_id: str) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            update bronze.shorts_progress
            set status = 'done', next_page_token = null, playlist_total = 0, updated_at = now()
            where backfill_id = %s and channel_id = %s
            """,
            (backfill_id, channel_id),
        )


def run_shorts_backfill(
    conn: PgConnection,
    client: YouTubeClient,
    *,
    backfill_id: str,
    data_dir: Path,
    run_id: str,
    max_pages: int | None = None,
) -> ShortsResult:
    """Page through every unfinished channel's Shorts playlist until done or out of budget."""
    register_channels(conn, backfill_id=backfill_id)
    result = ShortsResult(stop_reason="complete")

    for channel in unfinished_channels(conn, backfill_id=backfill_id):
        token = channel.next_page_token
        page_number = channel.pages_done + 1
        while True:
            if max_pages is not None and result.pages >= max_pages:
                result.stop_reason = "max_pages"
                return result
            if client.units_remaining < 1:
                result.stop_reason = "budget"
                return result
            try:
                page = client.get_playlist_page(channel.shorts_playlist_id, token)
            except PlaylistNotFoundError:
                log.info("Shorts #%d %s: no Shorts playlist", channel.seed_rank, channel.channel_id)
                mark_no_shorts_playlist(conn, backfill_id=backfill_id, channel_id=channel.channel_id)
                break
            except QuotaCapReachedError:
                result.stop_reason = "budget"
                return result
            except QuotaExceededError:
                result.stop_reason = "youtube_daily_quota"
                return result

            extracted_at = datetime.now(UTC).isoformat()
            path = (data_dir / "landing" / "shorts" / f"backfill_id={backfill_id}"
                    / f"channel_id={channel.channel_id}" / f"page_{page_number:05d}.jsonl")
            landing.write_jsonl(path, ({"video_id": v, "extracted_at": extracted_at} for v in page.video_ids))
            result.items_inserted += save_page(
                conn, backfill_id=backfill_id, channel_id=channel.channel_id, run_id=run_id,
                video_ids=page.video_ids, extracted_at=extracted_at,
                next_page_token=page.next_page_token, playlist_total=page.total_results,
            )
            result.pages += 1
            if not page.next_page_token:
                log.info("Shorts #%d %s: done, %d pages (%s listed)",
                         channel.seed_rank, channel.channel_id, page_number, page.total_results)
                break
            token = page.next_page_token
            page_number += 1

    return result
