"""Daily incremental pull, once the one-time backfill is complete.

Three steps, in this order:
  1. new uploads: read each channel's uploads playlist from the newest page and stop at the
     first page holding a video we already have. Fetch details for the new ones only.
  2. new Shorts: same walk over each channel's Shorts playlist, so new uploads get
     YouTube's own label. Runs after step 1, so every new video's label is checked after
     the video was stored (dbt relies on that ordering; see int_videos__features).
  3. recent stats: re-read view, like and comment counts for videos published in the last
     `stats_days` days (statistics part only), one reading per video per day.

Typical cost is about 200 units a day. Every write is idempotent, so a rerun the same day
changes nothing except replacing that day's stats readings.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from psycopg2.extensions import connection as PgConnection
from psycopg2.extras import Json, execute_values

from youtube_pipeline import bronze, landing, shorts
from youtube_pipeline.youtube_client import (
    PlaylistNotFoundError,
    QuotaCapReachedError,
    QuotaExceededError,
    YouTubeClient,
)

log = logging.getLogger(__name__)


@dataclass
class IncrementalResult:
    stop_reason: str = "complete"  # complete | budget | youtube_daily_quota
    new_videos: int = 0
    new_shorts: int = 0
    stats_read: int = 0
    pages: int = 0


class _OutOfQuota(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _known_ids(conn: PgConnection, table: str, backfill_id: str, ids: list[str]) -> set[str]:
    with conn, conn.cursor() as cur:
        cur.execute(
            # table is one of two internal names, never user input
            f"select video_id from bronze.{table} where backfill_id = %s and video_id = any(%s)",
            (backfill_id, ids),
        )
        return {row[0] for row in cur.fetchall()}


def _call(fn, *args, **kwargs):
    """Run one API call, turning quota errors into a clean stop."""
    try:
        return fn(*args, **kwargs)
    except QuotaCapReachedError as exc:
        raise _OutOfQuota("budget") from exc
    except QuotaExceededError as exc:
        raise _OutOfQuota("youtube_daily_quota") from exc


def pull_new_uploads(conn, client, *, backfill_id, data_dir, run_id, run_date, result) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            "select channel_id, uploads_playlist_id from bronze.backfill_progress "
            "where backfill_id = %s order by seed_rank",
            (backfill_id,),
        )
        channels = cur.fetchall()

    for channel_id, playlist_id in channels:
        token, page_number = None, 1
        while True:
            page = _call(client.get_playlist_page, playlist_id, token)
            known = _known_ids(conn, "raw_videos", backfill_id, page.video_ids)
            new_ids = [v for v in page.video_ids if v not in known]
            videos = _call(client.get_videos, new_ids) if new_ids else []
            extracted_at = _now()
            path = (data_dir / "landing" / "incremental" / f"run_date={run_date.isoformat()}"
                    / f"channel_id={channel_id}" / f"uploads_{page_number:03d}.jsonl")
            landing.write_jsonl(path, ({"video_id": v["id"], "extracted_at": extracted_at, "payload": v}
                                       for v in videos))
            # save_page keeps the checkpoint counters in step with the rows stored, which
            # the bronze Soda check verifies. next_page_token=None leaves the channel done.
            result.new_videos += bronze.save_page(
                conn, backfill_id=backfill_id, channel_id=channel_id, run_id=run_id,
                videos=list(landing.read_jsonl(path)), videos_listed=len(new_ids),
                next_page_token=None, playlist_total=page.total_results,
            )
            result.pages += 1
            # Newest first: once a page reaches a video we have, everything after it is known.
            if known or not page.next_page_token:
                break
            token, page_number = page.next_page_token, page_number + 1


def pull_new_shorts(conn, client, *, backfill_id, run_id, result) -> None:
    shorts.register_channels(conn, backfill_id=backfill_id)
    with conn, conn.cursor() as cur:
        cur.execute(
            "select channel_id, shorts_playlist_id from bronze.shorts_progress "
            "where backfill_id = %s order by seed_rank",
            (backfill_id,),
        )
        channels = cur.fetchall()

    for channel_id, playlist_id in channels:
        token = None
        while True:
            try:
                page = _call(client.get_playlist_page, playlist_id, token)
            except PlaylistNotFoundError:
                # Still no Shorts. Marking it refreshes the "checked at" time dbt relies on.
                shorts.mark_no_shorts_playlist(conn, backfill_id=backfill_id, channel_id=channel_id)
                break
            known = _known_ids(conn, "raw_shorts_playlist_items", backfill_id, page.video_ids)
            result.new_shorts += shorts.save_page(
                conn, backfill_id=backfill_id, channel_id=channel_id, run_id=run_id,
                video_ids=[v for v in page.video_ids if v not in known], extracted_at=_now(),
                next_page_token=None, playlist_total=page.total_results,
            )
            result.pages += 1
            if known or not page.next_page_token:
                break
            token = page.next_page_token


def refresh_recent_stats(conn, client, *, backfill_id, run_id, run_date, stats_days, result) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            select video_id, seed_channel_id
            from bronze.raw_videos
            where backfill_id = %s
              and (payload -> 'snippet' ->> 'publishedAt')::timestamptz >= now() - make_interval(days => %s)
            """,
            (backfill_id, stats_days),
        )
        channel_of = dict(cur.fetchall())
    if not channel_of:
        return

    videos = _call(client.get_videos, list(channel_of), parts="statistics,status")
    extracted_at = _now()
    with conn, conn.cursor() as cur:
        execute_values(
            cur,
            """
            insert into bronze.raw_video_stats
                (snapshot_date, video_id, seed_channel_id, extracted_at, run_id, payload)
            values %s
            on conflict (snapshot_date, video_id) do update
                set extracted_at = excluded.extracted_at, run_id = excluded.run_id, payload = excluded.payload
            """,
            [(run_date, v["id"], channel_of[v["id"]], extracted_at, run_id, Json(v)) for v in videos],
        )
    result.stats_read = len(videos)


def run_incremental(
    conn: PgConnection,
    client: YouTubeClient,
    *,
    backfill_id: str,
    data_dir: Path,
    run_id: str,
    run_date: date,
    stats_days: int = 30,
) -> IncrementalResult:
    result = IncrementalResult()
    try:
        pull_new_uploads(conn, client, backfill_id=backfill_id, data_dir=data_dir, run_id=run_id,
                         run_date=run_date, result=result)
        pull_new_shorts(conn, client, backfill_id=backfill_id, run_id=run_id, result=result)
        refresh_recent_stats(conn, client, backfill_id=backfill_id, run_id=run_id, run_date=run_date,
                             stats_days=stats_days, result=result)
    except _OutOfQuota as stop:
        # Everything saved so far is committed; the next run simply does it again.
        result.stop_reason = stop.reason
    log.info(
        "Incremental: %d new videos, %d new Shorts, %d stats readings, %d playlist pages (%s)",
        result.new_videos, result.new_shorts, result.stats_read, result.pages, result.stop_reason,
    )
    return result
