"""Resumable, quota-aware backfill of every seed channel's uploads.

One run:
  1. snapshot all seed channels (channels.list, 1 unit for all 50) into bronze.raw_channels
  2. register any new channels in bronze.backfill_progress
  3. for each unfinished channel, in seed rank order, page through its uploads playlist
     from the saved page token. Each page costs 2 units (playlistItems + videos) and is
     landed to a file, then loaded together with its checkpoint in one transaction.
  4. stop cleanly when the budget runs out or everything is done.

Rerunning picks up exactly where the last committed page left off, so the backfill
can be spread over as many days of quota as it needs.

Caveat: playlist page tokens are positions, not bookmarks. If a channel uploads new
videos between runs, everything shifts down and the resumed page repeats a few videos
(harmless: they are deduped). If a channel deletes videos between runs, a few could
be missed. Over a 2–3 day backfill that is a small, accepted risk.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from psycopg2.extensions import connection as PgConnection

from youtube_pipeline import bronze, landing
from youtube_pipeline.seeds import SeedChannel
from youtube_pipeline.youtube_client import QuotaCapReachedError, QuotaExceededError, YouTubeClient

log = logging.getLogger(__name__)

UNITS_PER_PAGE = 2  # one playlistItems.list call + one videos.list call


@dataclass
class BackfillResult:
    stop_reason: str  # complete | budget | max_pages | youtube_daily_quota
    pages: int = 0
    videos_inserted: int = 0


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def snapshot_channels(
    conn: PgConnection,
    client: YouTubeClient,
    seeds: list[SeedChannel],
    *,
    backfill_id: str,
    data_dir: Path,
    snapshot_date: date,
    run_id: str,
) -> list[dict]:
    """Fetch, land and load today's channel stats, and register channels for the backfill."""
    channels = client.get_channels([s.channel_id for s in seeds])
    found = {c["id"] for c in channels}
    missing = [s.channel_name for s in seeds if s.channel_id not in found]
    if missing:
        # A seed channel that no longer resolves (deleted, renamed ID) is a data problem
        # someone should look at, not something to silently skip.
        log.warning("Seed channels not returned by the API: %s", ", ".join(missing))

    extracted_at = _utc_now()
    records = [{"channel_id": c["id"], "extracted_at": extracted_at, "payload": c} for c in channels]
    out = landing.source_dir(data_dir, snapshot_date, "channels")
    landing.write_jsonl(out / "channels.jsonl", records)
    landing.write_manifest(out, {"run_id": run_id, "channels": len(records), "missing": missing})

    bronze.load_channel_snapshot(conn, snapshot_date=snapshot_date, run_id=run_id, records=records)
    bronze.register_channels(conn, backfill_id=backfill_id, seeds=seeds, channels=channels)
    log.info("Channel snapshot for %s: %d channels loaded", snapshot_date, len(records))
    return channels


def run_backfill(
    conn: PgConnection,
    client: YouTubeClient,
    *,
    backfill_id: str,
    data_dir: Path,
    run_id: str,
    max_pages: int | None = None,
) -> BackfillResult:
    """Page through unfinished channels until done, out of budget, or at max_pages."""
    result = BackfillResult(stop_reason="complete")

    for channel in bronze.unfinished_channels(conn, backfill_id=backfill_id):
        token = channel.next_page_token
        page_number = channel.pages_done + 1
        log.info(
            "Channel #%d %s: %s",
            channel.seed_rank, channel.channel_id,
            f"resuming at page {page_number}" if token else "starting",
        )

        while True:
            if max_pages is not None and result.pages >= max_pages:
                result.stop_reason = "max_pages"
                return result
            if client.units_remaining < UNITS_PER_PAGE:
                result.stop_reason = "budget"
                return result

            try:
                page = client.get_playlist_page(channel.uploads_playlist_id, token)
                videos = client.get_videos(page.video_ids)
            except QuotaCapReachedError:
                # Retries ate into the budget mid-page. Nothing for this page was saved,
                # so the next run simply redoes it.
                result.stop_reason = "budget"
                return result
            except QuotaExceededError:
                result.stop_reason = "youtube_daily_quota"
                return result

            extracted_at = _utc_now()
            path = landing.backfill_page_path(data_dir, backfill_id, channel.channel_id, page_number)
            landing.write_jsonl(
                path, ({"video_id": v["id"], "extracted_at": extracted_at, "payload": v} for v in videos)
            )
            inserted = bronze.save_page(
                conn,
                backfill_id=backfill_id,
                channel_id=channel.channel_id,
                run_id=run_id,
                videos=list(landing.read_jsonl(path)),
                videos_listed=len(page.video_ids),
                next_page_token=page.next_page_token,
                playlist_total=page.total_results,
            )
            result.pages += 1
            result.videos_inserted += inserted

            if page_number % 20 == 0 or not page.next_page_token:
                log.info(
                    "  page %d: %d listed, %d new (run total: %d pages, %d units)",
                    page_number, len(page.video_ids), inserted, result.pages, client.units_used,
                )
            if not page.next_page_token:
                log.info("Channel #%d done after %d pages", channel.seed_rank, page_number)
                break
            token = page.next_page_token
            page_number += 1

    return result
