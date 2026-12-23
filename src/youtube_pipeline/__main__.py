"""Command line entry point for running the pipeline steps outside Airflow.

    python -m youtube_pipeline run                     # extract both sources, then load
    python -m youtube_pipeline extract-artists         # one step at a time
    python -m youtube_pipeline extract-chart
    python -m youtube_pipeline load --snapshot-date 2026-12-22
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

import psycopg2

from youtube_pipeline.bronze import load_snapshot
from youtube_pipeline.config import load_settings
from youtube_pipeline.extract import extract_artist_uploads, extract_music_chart
from youtube_pipeline.landing import prune
from youtube_pipeline.seeds import read_artists
from youtube_pipeline.youtube_client import YouTubeAPIError, YouTubeClient

PIPELINE_TZ = ZoneInfo("America/Los_Angeles")
log = logging.getLogger("youtube_pipeline")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="youtube_pipeline")
    parser.add_argument("command", choices=["run", "extract-artists", "extract-chart", "load"])
    parser.add_argument(
        "--snapshot-date",
        type=date.fromisoformat,
        default=datetime.now(PIPELINE_TZ).date(),
        help="YYYY-MM-DD; defaults to today in America/Los_Angeles",
    )
    parser.add_argument("--run-id", default=None, help="defaults to manual__<timestamp>")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    settings = load_settings()
    run_id = args.run_id or f"manual__{datetime.now(PIPELINE_TZ).isoformat(timespec='seconds')}"
    log.info("command=%s snapshot_date=%s run_id=%s", args.command, args.snapshot_date, run_id)

    try:
        if args.command in ("run", "extract-artists"):
            client = YouTubeClient(settings.youtube_api_key, settings.quota_cap_per_run)
            extract_artist_uploads(
                client,
                read_artists(settings.seeds_path),
                data_dir=settings.data_dir,
                snapshot_date=args.snapshot_date,
                run_id=run_id,
            )
        if args.command in ("run", "extract-chart"):
            client = YouTubeClient(settings.youtube_api_key, settings.quota_cap_per_run)
            extract_music_chart(
                client,
                data_dir=settings.data_dir,
                snapshot_date=args.snapshot_date,
                run_id=run_id,
                region_codes=settings.chart_regions,
            )
        if args.command in ("run", "load"):
            conn = psycopg2.connect(**settings.warehouse_connect_kwargs())
            try:
                load_snapshot(conn, data_dir=settings.data_dir, snapshot_date=args.snapshot_date)
            finally:
                conn.close()
            # Only after a successful load: old landing files are no longer needed.
            removed = prune(
                settings.data_dir,
                today=args.snapshot_date,
                keep_days=settings.landing_retention_days,
            )
            if removed:
                log.info("Pruned landing folders: %s", ", ".join(d.isoformat() for d in removed))
    except YouTubeAPIError as exc:
        log.error("YouTube API failure: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
