"""Command line entry point for running the pipeline outside Airflow.

    python -m youtube_pipeline backfill                  # snapshot channels, resume the backfill and Shorts labels;
                                                         # once both are done, the daily incremental top-up
    python -m youtube_pipeline backfill --budget 100     # smaller quota budget for this run
    python -m youtube_pipeline backfill --max-pages 5    # stop after 5 pages (for testing)
    python -m youtube_pipeline refresh-channels          # channel stats snapshot only (1 unit)
    python -m youtube_pipeline status                    # per-channel progress and coverage
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import psycopg2

from youtube_pipeline import backfill, bronze, incremental, shorts
from youtube_pipeline.config import Settings, load_settings
from youtube_pipeline.landing import prune
from youtube_pipeline.seeds import read_channels
from youtube_pipeline.youtube_client import YouTubeAPIError, YouTubeClient

PIPELINE_TZ = ZoneInfo("America/Los_Angeles")
log = logging.getLogger("youtube_pipeline")


def cmd_backfill(settings: Settings, args: argparse.Namespace) -> int:
    budget = args.budget or settings.quota_cap_per_run
    run_id = args.run_id or f"manual__{datetime.now(PIPELINE_TZ).isoformat(timespec='seconds')}"
    snapshot_date: date = args.snapshot_date
    client = YouTubeClient(settings.youtube_api_key, budget)
    started_at = datetime.now(UTC)
    log.info("backfill_id=%s run_id=%s budget=%d units", settings.backfill_id, run_id, budget)

    conn = psycopg2.connect(**settings.warehouse_connect_kwargs())
    result = backfill.BackfillResult(stop_reason="error")
    try:
        bronze.ensure_bronze_tables(conn)
        backfill.snapshot_channels(
            conn, client, read_channels(settings.seeds_path),
            backfill_id=settings.backfill_id, data_dir=settings.data_dir,
            snapshot_date=snapshot_date, run_id=run_id,
        )
        result = backfill.run_backfill(
            conn, client, backfill_id=settings.backfill_id, data_dir=settings.data_dir,
            run_id=run_id, max_pages=args.max_pages,
        )
        if result.stop_reason == "complete":
            # Uploads are all in: spend what's left labelling Shorts from YouTube's own lists.
            pages_left = None if args.max_pages is None else args.max_pages - result.pages
            shorts_result = shorts.run_shorts_backfill(
                conn, client, backfill_id=settings.backfill_id, data_dir=settings.data_dir,
                run_id=run_id, max_pages=pages_left,
            )
            log.info("Shorts labels: %d pages, %d new IDs", shorts_result.pages, shorts_result.items_inserted)
            result.pages += shorts_result.pages
            result.stop_reason = shorts_result.stop_reason
        if result.stop_reason == "complete" and args.max_pages is None:
            # The one-time backfill is finished: from here on each run is a daily top-up.
            inc = incremental.run_incremental(
                conn, client, backfill_id=settings.backfill_id, data_dir=settings.data_dir,
                run_id=run_id, run_date=snapshot_date, stats_days=settings.incremental_stats_days,
            )
            result.pages += inc.pages
            result.videos_inserted += inc.new_videos
            result.stop_reason = inc.stop_reason
    except YouTubeAPIError as exc:
        log.error("YouTube API failure: %s", exc)
    finally:
        # Record every run that got as far as connecting, including failed ones.
        if not conn.closed:
            conn.rollback()  # clear any half-done transaction before writing the audit row
            bronze.record_run(
                conn, run_id=run_id, backfill_id=settings.backfill_id, started_at=started_at,
                finished_at=datetime.now(UTC), quota_cap=budget,
                quota_units=client.units_used, pages=result.pages,
                videos_inserted=result.videos_inserted, stop_reason=result.stop_reason,
            )
            conn.close()

    log.info(
        "Run finished: stop_reason=%s pages=%d new_videos=%d quota_units=%d/%d",
        result.stop_reason, result.pages, result.videos_inserted, client.units_used, budget,
    )
    prune(settings.data_dir, today=snapshot_date, keep_days=settings.landing_retention_days)
    # Running out of budget is the plan, not a failure: the next run resumes.
    return 1 if result.stop_reason == "error" else 0


def cmd_refresh_channels(settings: Settings, args: argparse.Namespace) -> int:
    """Weekly refresh: one channels.list call snapshots all 50 channels' stats."""
    run_id = args.run_id or f"manual__{datetime.now(PIPELINE_TZ).isoformat(timespec='seconds')}"
    client = YouTubeClient(settings.youtube_api_key, args.budget or 5)
    conn = psycopg2.connect(**settings.warehouse_connect_kwargs())
    try:
        bronze.ensure_bronze_tables(conn)
        backfill.snapshot_channels(
            conn, client, read_channels(settings.seeds_path),
            backfill_id=settings.backfill_id, data_dir=settings.data_dir,
            snapshot_date=args.snapshot_date, run_id=run_id,
        )
    except YouTubeAPIError as exc:
        log.error("YouTube API failure: %s", exc)
        return 1
    finally:
        conn.close()
    log.info("Channel refresh done: %d quota units", client.units_used)
    return 0


def cmd_status(settings: Settings, args: argparse.Namespace) -> int:
    conn = psycopg2.connect(**settings.warehouse_connect_kwargs())
    try:
        rows = bronze.progress_report(conn, backfill_id=settings.backfill_id)
    finally:
        conn.close()
    header = f"{'#':>3}  {'channel':<30} {'status':<11} {'pages':>5} {'stored':>7} {'reported':>8} {'coverage':>8}"
    print(header)
    print("-" * len(header))
    for r in rows:
        coverage = f"{r['coverage']:.1%}" if r["coverage"] is not None else ""
        print(
            f"{r['seed_rank']:>3}  {(r['title'] or '')[:30]:<30} {r['status']:<11} {r['pages_done']:>5} "
            f"{r['videos_stored']:>7} {r['reported_videos'] or 0:>8} {coverage:>8}"
        )
    done = sum(r["status"] == "done" for r in rows)
    stored = sum(r["videos_stored"] for r in rows)
    print(f"\n{done}/{len(rows)} channels done, {stored:,} videos stored (backfill_id={settings.backfill_id})")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="youtube_pipeline")
    parser.add_argument("command", choices=["backfill", "refresh-channels", "status"])
    parser.add_argument(
        "--snapshot-date", type=date.fromisoformat, default=datetime.now(PIPELINE_TZ).date(),
        help="date for the channel snapshot, YYYY-MM-DD; defaults to today in America/Los_Angeles",
    )
    parser.add_argument("--run-id", default=None, help="defaults to manual__<timestamp>")
    parser.add_argument("--budget", type=int, default=None, help="quota units for this run")
    parser.add_argument("--max-pages", type=int, default=None, help="stop after this many pages")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings()
    commands = {"backfill": cmd_backfill, "refresh-channels": cmd_refresh_channels, "status": cmd_status}
    return commands[args.command](settings, args)


if __name__ == "__main__":
    sys.exit(main())
