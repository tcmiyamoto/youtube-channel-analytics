"""Extract steps: call the API and write results to the landing zone.

Each function is one Airflow task later (extract_artist_channels, extract_music_chart),
so they share nothing in memory and can run in parallel.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from pathlib import Path

from youtube_pipeline import landing
from youtube_pipeline.seeds import Artist
from youtube_pipeline.youtube_client import YouTubeClient

log = logging.getLogger(__name__)

SOURCE_ARTIST_UPLOADS = "artist_uploads"
SOURCE_MUSIC_CHART = "music_chart"

MUSIC_CATEGORY_ID = "10"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def extract_artist_uploads(
    client: YouTubeClient,
    artists: list[Artist],
    *,
    data_dir: Path,
    snapshot_date: date,
    run_id: str,
) -> dict:
    """For each seed artist: channel -> uploads playlist -> every video's details."""
    out = landing.source_dir(data_dir, snapshot_date, SOURCE_ARTIST_UPLOADS)
    landing.clear(out)
    started_at = _utc_now()

    channels: list[dict] = []
    videos_by_id: dict[str, dict] = {}
    missing_handles: list[str] = []

    for i, artist in enumerate(artists, start=1):
        channel = client.get_channel_by_handle(artist.channel_handle)
        if channel is None:
            log.warning("No channel found for %s (%s); skipping", artist.artist_name, artist.channel_handle)
            missing_handles.append(artist.channel_handle)
            continue
        channels.append(
            {
                "channel_id": channel["id"],
                "channel_handle": artist.channel_handle,
                "extracted_at": _utc_now(),
                "payload": channel,
            }
        )

        # An official artist channel's uploads playlist also contains videos owned by
        # channels merged into it (typically the artist's VEVO channel). Those videos'
        # snippet.channelId is the VEVO channel, so record which seed channel we found
        # them under: that, not the owning channel, says which artist they belong to.
        uploads_playlist = channel["contentDetails"]["relatedPlaylists"]["uploads"]
        video_ids = list(dict.fromkeys(client.iter_playlist_video_ids(uploads_playlist)))
        videos = client.get_videos(video_ids)
        extracted_at = _utc_now()
        for video in videos:
            videos_by_id[video["id"]] = {
                "video_id": video["id"],
                "source": SOURCE_ARTIST_UPLOADS,
                "seed_channel_id": channel["id"],
                "extracted_at": extracted_at,
                "payload": video,
            }
        log.info(
            "[%d/%d] %s: %d videos (quota used so far: %d)",
            i, len(artists), artist.artist_name, len(videos), client.units_used,
        )

    landing.write_jsonl(out / "channels.jsonl", channels)
    landing.write_jsonl(out / "videos.jsonl", videos_by_id.values())
    manifest = {
        "source": SOURCE_ARTIST_UPLOADS,
        "snapshot_date": snapshot_date.isoformat(),
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": _utc_now(),
        "quota_units": client.units_used,
        "channels": len(channels),
        "videos": len(videos_by_id),
        "chart_entries": 0,
        "missing_handles": missing_handles,
    }
    landing.write_manifest(out, manifest)
    log.info(
        "artist_uploads done: %d channels, %d videos, %d quota units",
        len(channels), len(videos_by_id), client.units_used,
    )
    return manifest


def extract_music_chart(
    client: YouTubeClient,
    *,
    data_dir: Path,
    snapshot_date: date,
    run_id: str,
    region_codes: list[str],
    max_pages: int = 4,
) -> dict:
    """Daily Music chart (mostPopular, category 10) for each region.

    Rank is the position in that region's response. A video charting in several
    regions gets one chart entry per region but is stored once in videos.jsonl.
    """
    out = landing.source_dir(data_dir, snapshot_date, SOURCE_MUSIC_CHART)
    landing.clear(out)
    started_at = _utc_now()

    videos_by_id: dict[str, dict] = {}
    entries: list[dict] = []
    for region_code in region_codes:
        chart = client.get_most_popular(
            category_id=MUSIC_CATEGORY_ID, region_code=region_code, max_pages=max_pages
        )
        extracted_at = _utc_now()
        for rank, video in enumerate(chart, start=1):
            entries.append(
                {
                    "region_code": region_code,
                    "rank": rank,
                    "video_id": video["id"],
                    "extracted_at": extracted_at,
                }
            )
            videos_by_id[video["id"]] = {
                "video_id": video["id"],
                "source": SOURCE_MUSIC_CHART,
                "extracted_at": extracted_at,
                "payload": video,
            }
        log.info("chart %s: %d entries", region_code, len(chart))
    videos = list(videos_by_id.values())

    landing.write_jsonl(out / "videos.jsonl", videos)
    landing.write_jsonl(out / "chart_entries.jsonl", entries)
    manifest = {
        "source": SOURCE_MUSIC_CHART,
        "snapshot_date": snapshot_date.isoformat(),
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": _utc_now(),
        "quota_units": client.units_used,
        "channels": 0,
        "videos": len(videos),
        "chart_entries": len(entries),
        "regions": region_codes,
        "missing_handles": [],
    }
    landing.write_manifest(out, manifest)
    log.info(
        "music_chart done: %d regions, %d entries, %d distinct videos, %d quota units",
        len(region_codes), len(entries), len(videos), client.units_used,
    )
    return manifest
